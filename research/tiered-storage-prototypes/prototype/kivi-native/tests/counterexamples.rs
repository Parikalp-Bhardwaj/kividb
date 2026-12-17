//! Counterexamples for RENAME and COPY, write-first GETDEL and GETSET, and TTL
//! changes, each a deterministic interleaving: the "between" hooks run after a
//! capture's fetch, with no lock held, which is where a parked command waits in
//! KiviDB.
#![cfg(all(not(loom), feature = "tier"))]

use std::sync::atomic::Ordering::Relaxed;

use kivi_native::{Config, Error, Order, RecordCheck, Revalidate, Store};

const FAR: u64 = 4_000_000_000_000;

fn with(f: impl FnOnce(&mut Config)) -> Store {
    let mut cfg = Config {
        shards: 4,
        propagate: true,
        ..Config::default()
    };
    f(&mut cfg);
    Store::new(cfg)
}

fn store() -> Store {
    with(|_| {})
}

fn v(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

fn cold(s: &Store, key: &[u8], val: &[u8]) {
    s.set(key, val);
    assert_eq!(s.demote(key), kivi_native::Demote::Done);
}

// (a) RENAME / COPY

#[test]
fn a1_key_checked_records_break_rename_and_copy() {
    let s = with(|c| c.check = RecordCheck::Key);
    cold(&s, b"a", b"va");
    s.rename(b"a", b"b").unwrap();
    assert_eq!(
        s.get(b"b"),
        Err(Error::Corrupt),
        "record says key a, reader is b"
    );
    s.copy(b"b", b"c", false).unwrap();
    assert_eq!(s.get(b"c"), Err(Error::Corrupt));
    assert_eq!(s.incr(b"c"), Err(Error::Corrupt));
}

#[test]
fn a1_extent_checked_records_survive_rename_and_copy() {
    let s = store();
    cold(&s, b"a", b"va");
    s.rename(b"a", b"b").unwrap();
    assert_eq!(s.get(b"b").unwrap(), v("va"));
    s.copy(b"b", b"c", false).unwrap();
    assert_eq!(s.get(b"c").unwrap(), v("va"));
    s.assert_no_leaks();
}

#[test]
fn a2_copy_shares_the_extent_and_del_of_one_alias_keeps_the_other() {
    let s = store();
    cold(&s, b"a", b"old");
    s.copy(b"a", b"b", false).unwrap();
    let ext = s.room(b"a").unwrap().ext;
    assert_eq!(s.room(b"b").unwrap().ext, ext);
    assert_eq!(s.tier().refs(ext), 2);
    assert!(s.del(b"a"));
    assert_eq!(s.tier().refs(ext), 1);
    assert_eq!(s.get(b"b").unwrap(), v("old"));
    cold(&s, b"a", b"new");
    assert_ne!(
        s.room(b"a").unwrap().ext,
        ext,
        "the shared id is still referenced"
    );
    assert_eq!(s.get(b"a").unwrap(), v("new"));
    assert_eq!(s.get(b"b").unwrap(), v("old"));
    s.rename(b"b", b"a").unwrap();
    assert_eq!(s.get(b"a").unwrap(), v("old"));
    s.assert_no_leaks();
    assert_eq!(s.tier().live().0, 1);
}

#[test]
fn a3_aliases_have_independent_ttls() {
    let s = store();
    cold(&s, b"a", b"x");
    s.copy(b"a", b"b", false).unwrap();
    assert!(s.expire_at(b"b", FAR));
    assert_eq!(s.ttl(b"a"), None);
    assert_eq!(s.ttl(b"b"), Some(FAR));
    assert!(s.expire_at(b"a", FAR + 5));
    assert!(s.persist(b"b"));
    assert_eq!(s.ttl(b"a"), Some(FAR + 5));
    assert_eq!(s.ttl(b"b"), None);
    assert!(s.expire_at(b"a", kivi_native::clock::now() - 1));
    assert_eq!(s.get(b"a").unwrap(), None);
    assert_eq!(s.get(b"b").unwrap(), v("x"));
    assert_eq!(s.room(b"b").unwrap().ext, s.tier().live().0 as u32 - 1);
    s.assert_no_leaks();
}

#[test]
fn a4_stale_locator_reads_corrupt_never_another_value() {
    let s = store();
    cold(&s, b"a", b"first");
    let cap = s.capture_cold(b"a").unwrap();
    let (ext, generation) = (cap.ext, cap.generation);
    drop(cap);
    assert!(s.del(b"a"));
    cold(&s, b"c", b"other");
    assert_eq!(s.room(b"c").unwrap().ext, ext, "the freed id was reused");
    assert_eq!(s.tier().read(ext, generation, b"a"), Err(Error::Corrupt));
    assert_eq!(s.tier().read(ext, generation + 1, b"c").unwrap(), b"other");
}

#[test]
fn a4_capture_holds_the_extent_across_del_and_id_reuse() {
    let s = store();
    cold(&s, b"a", b"first");
    let cap = s.capture_cold(b"a").unwrap();
    assert!(s.del(b"a"));
    cold(&s, b"c", b"other");
    assert_ne!(s.room(b"c").unwrap().ext, cap.ext, "held id is not reused");
    assert_eq!(s.fetch(&cap).unwrap().0, b"first");
    drop(cap);
    s.assert_no_leaks();
}

#[test]
fn a5_capture_outlives_rename_and_recreate_under_the_old_name() {
    let s = store();
    cold(&s, b"a", b"v1");
    let cap = s.capture_cold(b"a").unwrap();
    s.rename(b"a", b"b").unwrap();
    cold(&s, b"a", b"v2");
    assert_ne!(s.room(b"a").unwrap().ext, cap.ext);
    assert_eq!(s.fetch(&cap).unwrap().0, b"v1", "linearized at the capture");
    drop(cap);
    assert_eq!(s.get(b"a").unwrap(), v("v2"));
    assert_eq!(s.get(b"b").unwrap(), v("v1"));
    s.assert_no_leaks();
}

#[test]
fn a5_rmw_on_a_renamed_away_key_starts_from_absent() {
    let s = store();
    cold(&s, b"a", b"10");
    let r = s.incr_with(b"a", &mut |_| s.rename(b"a", b"b").unwrap());
    assert_eq!(r, Ok(1));
    assert_eq!(s.get(b"b").unwrap(), v("10"));
    assert_eq!(s.log(), ["SET a", "RENAME a b", "INCR a"]);
}

/// An A-style residency pin promises the key will not turn cold.
#[test]
fn a6_rename_of_a_cold_key_onto_a_pinned_key_breaks_the_pin_unless_refused() {
    for respect in [false, true] {
        let s = with(|c| c.cold_writers_respect_pins = respect);
        s.set(b"dst", b"hot");
        cold(&s, b"src", b"cold");
        s.pin(b"dst");
        let r = s.rename(b"src", b"dst");
        if respect {
            assert_eq!(r, Err(Error::Busy));
            assert_eq!(s.is_cold(b"dst"), Some(false));
        } else {
            assert_eq!(r, Ok(()));
            assert_eq!(s.is_cold(b"dst"), Some(true), "pinned key turned cold");
        }
        cold(&s, b"src2", b"cold");
        let r = s.copy(b"src2", b"dst", true);
        assert_eq!(r.is_err(), respect);
        s.unpin(b"dst");
        s.rename(b"src2", b"dst").unwrap();
        assert_eq!(s.is_cold(b"dst"), Some(true));
    }
}

#[test]
fn a6_rename_into_a_pinned_rmw_breaks_cs_capture_bound_unless_refused() {
    for respect in [false, true] {
        let s = with(|c| {
            c.cold_writers_respect_pins = respect;
            c.max_rounds = 1;
        });
        cold(&s, b"dst", b"5");
        cold(&s, b"src", b"100");
        let mut renamed = None;
        let r = s.incr_with(b"dst", &mut |_| {
            if renamed.is_none() {
                renamed = Some(s.rename(b"src", b"dst"));
            }
        });
        if respect {
            assert_eq!(renamed, Some(Err(Error::Busy)));
            assert_eq!(r, Ok(6));
        } else {
            assert_eq!(renamed, Some(Ok(())));
            assert_eq!(
                r,
                Err(Error::Unbounded),
                "a pinned RMW had to capture twice"
            );
            assert_eq!(s.get(b"dst").unwrap(), v("100"));
        }
        s.assert_no_leaks();
    }
}

// (b) write-first GETDEL / GETSET

#[test]
fn b1_write_first_getdel_with_a_read_error_loses_the_value() {
    let s = store();
    cold(&s, b"k", b"precious");
    s.tier().fail_reads(1);
    assert_eq!(s.getdel(b"k", Order::WriteFirst), Err(Error::Io));
    assert_eq!(
        s.get(b"k").unwrap(),
        None,
        "deleted although the client got an error"
    );
    assert_eq!(s.log(), ["SET k", "GETDEL k"], "and propagated");
    assert_eq!(
        s.getdel(b"k", Order::WriteFirst).unwrap(),
        None,
        "a retry cannot get it back"
    );
    s.assert_no_leaks();
}

#[test]
fn b2_capture_first_getdel_with_a_read_error_changes_nothing() {
    let s = store();
    cold(&s, b"k", b"precious");
    s.tier().fail_reads(1);
    assert_eq!(s.getdel(b"k", Order::CaptureFirst), Err(Error::Io));
    assert_eq!(s.is_cold(b"k"), Some(true));
    assert_eq!(s.log(), ["SET k"]);
    assert_eq!(s.getdel(b"k", Order::CaptureFirst).unwrap(), v("precious"));
    assert_eq!(s.log(), ["SET k", "GETDEL k"]);
    s.assert_no_leaks();
}

#[test]
fn b3_getset_same_pair() {
    let s = store();
    cold(&s, b"k", b"old");
    s.tier().fail_reads(1);
    assert_eq!(s.getset(b"k", b"new", Order::WriteFirst), Err(Error::Io));
    assert_eq!(s.get(b"k").unwrap(), v("new"));
    assert_eq!(s.log().last().unwrap(), "GETSET k");

    let s = store();
    cold(&s, b"k", b"old");
    s.tier().fail_reads(1);
    assert_eq!(s.getset(b"k", b"new", Order::CaptureFirst), Err(Error::Io));
    assert_eq!(s.get(b"k").unwrap(), v("old"));
    assert_eq!(s.log(), ["SET k"]);
    assert_eq!(
        s.getset(b"k", b"new", Order::CaptureFirst).unwrap(),
        v("old")
    );
}

#[test]
fn b4_reply_admission_after_the_write_also_loses_the_value() {
    for order in [Order::WriteFirst, Order::CaptureFirst] {
        let s = with(|c| c.reply_limit = 10);
        cold(&s, b"k", &[b'z'; 100]);
        assert_eq!(s.getdel(b"k", order), Err(Error::ReplyLimit));
        let gone = s.get(b"k") == Ok(None);
        assert_eq!(gone, order == Order::WriteFirst);
        assert_eq!(s.log().len(), if gone { 2 } else { 1 });
        assert_eq!(s.reserved(), 0);
    }
}

#[test]
fn b5_capture_first_propagates_after_writes_that_won_the_race() {
    let s = store();
    cold(&s, b"k", b"v1");
    let r = s.getdel_with(b"k", Order::CaptureFirst, &mut |_| s.set(b"k", b"v2"));
    assert_eq!(r.unwrap(), v("v2"));
    assert_eq!(s.log(), ["SET k", "SET k", "GETDEL k"]);
    let mut seen = 0;
    cold(&s, b"k", b"v3");
    let r = s.getdel_with(b"k", Order::CaptureFirst, &mut |_| seen = s.reserved());
    assert_eq!(r.unwrap(), v("v3"));
    assert_eq!(seen, 2, "reply bytes reserved before the mutation");
    s.assert_no_leaks();
}

// (c) TTL changes and bounded RMW

#[test]
fn c0_source_behaviour_ttl_change_keeps_the_entry_only_when_nobody_holds_it() {
    let s = store();
    s.set_ex(b"k", b"v", FAR);
    let id = s.entry_id(b"k");
    s.expire_at(b"k", FAR + 1);
    assert_eq!(
        s.entry_id(b"k"),
        id,
        "in place: has a TTL, only the table holds it"
    );
    let held = s.hold(b"k").unwrap();
    s.expire_at(b"k", FAR + 2);
    assert_ne!(s.entry_id(b"k"), Some(held.id()), "held: remade");
    drop(held);
    let id = s.entry_id(b"k");
    s.persist(b"k");
    assert_ne!(s.entry_id(b"k"), id, "PERSIST always remakes");
    let id = s.entry_id(b"k");
    s.expire_at(b"k", FAR);
    assert_ne!(s.entry_id(b"k"), id, "adding a TTL room remakes");
}

fn ttl_race(
    mode: Revalidate,
    max_rounds: u32,
    change: impl Fn(&Store, u32),
) -> (Result<i64, Error>, u64, Store) {
    let s = with(|c| {
        c.revalidate = mode;
        c.max_rounds = max_rounds;
    });
    s.set_ex(b"n", b"1", FAR);
    s.demote(b"n");
    let r = s.incr_with(b"n", &mut |round| change(&s, round));
    let captures = s.stats.captures.load(Relaxed);
    (r, captures, s)
}

#[test]
fn c1_entry_identity_lets_expire_break_a_pinned_capture() {
    let (r, captures, s) = ttl_race(Revalidate::Entry, 1, |s, _| {
        assert!(s.pinned(b"n"), "C's late pin is held");
        s.expire_at(b"n", FAR + 7);
    });
    assert_eq!(
        r,
        Err(Error::Unbounded),
        "needed a second capture after its last"
    );
    assert_eq!(captures, 1);
    assert_eq!(s.get(b"n").unwrap(), v("1"), "the value never changed");
    assert_eq!(s.ttl(b"n"), Some(FAR + 7));
}

#[test]
fn c1_entry_identity_lets_persist_break_a_pinned_capture() {
    let (r, _, _) = ttl_race(Revalidate::Entry, 1, |s, _| {
        s.persist(b"n");
    });
    assert_eq!(r, Err(Error::Unbounded));
}

#[test]
fn c2_without_a_pin_expire_alone_forces_unbounded_captures_under_entry_identity() {
    let (r, captures, _) = ttl_race(Revalidate::Entry, 50, |s, round| {
        s.expire_at(b"n", FAR + round as u64);
    });
    assert_eq!(r, Err(Error::Unbounded));
    assert_eq!(captures, 50);
}

#[test]
fn c3_value_identity_applies_across_expire_and_persist_and_keeps_the_new_ttl() {
    for persist in [false, true] {
        let (r, captures, s) = ttl_race(Revalidate::Value, 1, |s, _| {
            if persist {
                s.persist(b"n");
            } else {
                s.expire_at(b"n", FAR + 7);
            }
        });
        assert_eq!(r, Ok(2));
        assert_eq!(captures, 1);
        assert_eq!(s.ttl(b"n"), if persist { None } else { Some(FAR + 7) });
        s.assert_no_leaks();
    }
}

#[test]
fn c4_value_identity_still_refuses_a_changed_value() {
    let (r, captures, s) = ttl_race(Revalidate::Value, 3, |s, round| {
        if round == 1 {
            s.set(b"n", b"40");
            s.demote(b"n");
        }
    });
    assert_eq!(r, Ok(41));
    assert_eq!(captures, 2);
    s.assert_no_leaks();
}

#[test]
fn c5_value_identity_survives_promote_and_clean_redemote() {
    let (r, _, s) = ttl_race(Revalidate::Value, 1, |s, _| {
        s.promote(b"n", true, 1).unwrap();
        s.unpin(b"n");
        assert_eq!(s.demote(b"n"), kivi_native::Demote::Done);
        s.pin(b"n");
    });
    assert_eq!(r, Ok(2));
    assert_eq!(
        s.stats.applied_from_fetch.load(Relaxed),
        1,
        "same extent: no recapture"
    );
}

#[test]
fn c6_ttl_change_during_demotion_aborts_it_harmlessly() {
    let s = store();
    s.set_ex(b"k", b"v", FAR);
    let d = s.demote_with(b"k", &mut || {
        s.expire_at(b"k", FAR + 1);
    });
    assert_eq!(d, kivi_native::Demote::Changed);
    assert_eq!(s.ttl(b"k"), Some(FAR + 1));
    assert_eq!(s.get(b"k").unwrap(), v("v"));
    assert_eq!(s.demote(b"k"), kivi_native::Demote::Done);
    s.assert_no_leaks();
}

#[test]
fn c7_demotion_refuses_a_pinned_key_and_a_changed_value() {
    let s = store();
    s.set(b"k", b"v1");
    let d = s.demote_with(b"k", &mut || s.set(b"k", b"v2"));
    assert_eq!(d, kivi_native::Demote::Changed);
    assert_eq!(s.get(b"k").unwrap(), v("v2"));
    s.pin(b"k");
    assert_eq!(s.demote(b"k"), kivi_native::Demote::Pinned);
    s.unpin(b"k");
    s.assert_no_leaks();
}
