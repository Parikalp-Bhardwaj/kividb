//! Ports of models/concurrency/tests/interleavings.rs, run against the real
//! prototype types. Run with:
//!   RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 cargo test --release --test loom
#![cfg(loom)]

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use loom::sync::atomic::AtomicBool;
use loom::sync::Arc;
use tierpoc::*;

fn explore(name: &str, f: impl Fn() + Sync + Send + 'static) {
    let runs = std::sync::Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    let mut b = loom::model::Builder::new();
    if b.preemption_bound.is_none() {
        b.preemption_bound = Some(3);
    }
    let bound = b.preemption_bound;
    let started = std::time::Instant::now();
    struct Report<F: Fn()>(F);
    impl<F: Fn()> Drop for Report<F> {
        fn drop(&mut self) {
            (self.0)()
        }
    }
    let _report = Report(move || {
        eprintln!(
            "[{name}] preemption bound {bound:?}: {} executions in {:.2?}",
            runs.load(SeqCst),
            started.elapsed()
        )
    });
    b.check(move || {
        counted.fetch_add(1, SeqCst);
        f()
    });
}

fn cfg(pins: PinKind, promote: Promote) -> Config {
    Config {
        shards: 1,
        pin_stripes: 8,
        mode: Mode::Tiered,
        pins,
        promote,
        keep_clean_copy: true,
        promote_floor: 0,
        max_rounds: 3,
        ..Config::default()
    }
}

fn b(v: i64) -> Bytes {
    v.to_string().as_bytes().into()
}

fn val(v: &Value) -> Option<i64> {
    match v {
        Value::Nil => None,
        Value::Bulk(b) => Some(std::str::from_utf8(b).unwrap().parse().unwrap()),
        Value::Int(n) => Some(*n),
        other => panic!("unexpected reply {other:?}"),
    }
}

/// Maps protocol errors to the invariant they break, so `should_panic`
/// tests can name it.
fn check<T>(r: Result<T, Error>) -> T {
    match r {
        Ok(v) => v,
        Err(Error::ColdInHandler) => panic!("I5 violated: a handler found the key cold"),
        Err(Error::Corrupt) => panic!("I2 violated: the read returned another record"),
        Err(e) => panic!("unexpected error {e:?}"),
    }
}

fn assert_no_leaks(s: &Store) {
    let leaks = s.leaks();
    assert!(leaks.is_empty(), "leak: {leaks:?}");
}

fn now(s: &Store, k: &[u8]) -> Option<i64> {
    s.peek(k).map(|v| std::str::from_utf8(&v).unwrap().parse().unwrap())
}

fn setup(c: Config, initial: i64, cold: bool) -> Arc<Store> {
    let s = Store::new(c);
    let client = Client::new(usize::MAX);
    s.set(&client, b"k", b(initial)).unwrap();
    if cold {
        assert_eq!(s.demote(b"k"), Demote::Done);
        if s.config().promote == Promote::OnSecondMiss {
            // Spend the first miss here, so the command under test promotes.
            s.get(&client, b"k").unwrap();
        }
    }
    Arc::new(s)
}

/// GET against one sequential writer and one demotion attempt. The reply must
/// be a state between the writes done before the GET started (`lo`) and those
/// started before it ended (`hi`); the final value must be the last write.
fn get_vs_writer(c: Config, initial: i64, cold: bool, ops: &'static [Option<i64>]) {
    let mut states = vec![Some(initial)];
    states.extend_from_slice(ops);
    let s = setup(c, initial, cold);
    let started = std::sync::Arc::new(AtomicUsize::new(0));
    let done = std::sync::Arc::new(AtomicUsize::new(0));

    let reader = {
        let (s, started, done) = (s.clone(), started.clone(), done.clone());
        loom::thread::spawn(move || {
            let lo = done.load(SeqCst);
            let client = Client::new(usize::MAX);
            let got = val(&check(s.get(&client, b"k")).value);
            (lo, started.load(SeqCst), got)
        })
    };
    let writer = {
        let s = s.clone();
        loom::thread::spawn(move || {
            let client = Client::new(usize::MAX);
            for (i, op) in ops.iter().enumerate() {
                started.store(i + 1, SeqCst);
                match op {
                    Some(v) => check(s.set(&client, b"k", b(*v))),
                    None => check(s.del(&client, b"k")),
                };
                done.store(i + 1, SeqCst);
            }
        })
    };
    let demoter = {
        let s = s.clone();
        loom::thread::spawn(move || {
            s.demote(b"k");
        })
    };
    let (lo, hi, got) = reader.join().unwrap();
    writer.join().unwrap();
    demoter.join().unwrap();
    assert!(
        states[lo..=hi].contains(&got),
        "not linearizable: GET returned {got:?}, allowed {:?}",
        &states[lo..=hi]
    );
    let last = *states.last().unwrap();
    assert_eq!(now(&s, b"k"), last, "lost update: final value is not the last write");
    assert_no_leaks(&s);
}

/// INCR 10 against a writer and a demoter (or two). `legal` lists the
/// allowed (INCR reply, final value) pairs.
fn incr_vs_writer(c: Config, initial: i64, cold: bool, ops: &'static [Option<i64>], demotions: usize, legal: &'static [(i64, i64)]) -> StatsSnapshot {
    let s = setup(c, initial, cold);
    let incr = {
        let s = s.clone();
        loom::thread::spawn(move || {
            let client = Client::new(usize::MAX);
            let got = val(&check(s.incr(&client, b"k", 10)).value).unwrap();
            got
        })
    };
    let writer = (!ops.is_empty()).then(|| {
        let s = s.clone();
        loom::thread::spawn(move || {
            let client = Client::new(usize::MAX);
            for op in ops {
                match op {
                    Some(v) => check(s.set(&client, b"k", b(*v))),
                    None => check(s.del(&client, b"k")),
                };
            }
        })
    });
    let demoter = {
        let s = s.clone();
        loom::thread::spawn(move || {
            for _ in 0..demotions {
                s.demote(b"k");
            }
        })
    };
    let got = incr.join().unwrap();
    if let Some(w) = writer {
        w.join().unwrap();
    }
    demoter.join().unwrap();
    let fin = now(&s, b"k").unwrap();
    assert!(
        legal.contains(&(got, fin)),
        "lost update: INCR returned {got}, final {fin}; legal {legal:?}"
    );
    assert_no_leaks(&s);
    s.stats()
}

// ---- 1. Pre-check pins, SET replaces the entry, the demoter offloads it.

#[test]
fn key_pin_closes_the_window() {
    explore("key_pin_closes_the_window", || {
        get_vs_writer(cfg(PinKind::Key, Promote::Never), 1, false, &[Some(2)])
    });
}

#[test]
#[should_panic(expected = "I5 violated")]
fn entry_pin_lets_handler_see_cold() {
    explore("entry_pin_lets_handler_see_cold", || {
        get_vs_writer(cfg(PinKind::Entry, Promote::Never), 1, false, &[Some(2)])
    });
}

// ---- 2. A fetch in flight against DEL + SET (version ABA, extent reuse).

#[test]
fn key_pin_survives_del_set_during_direct_read() {
    explore("key_pin_survives_del_set_during_direct_read", || {
        get_vs_writer(cfg(PinKind::Key, Promote::Never), 1, true, &[None, Some(3)])
    });
}

#[test]
fn key_pin_survives_del_set_during_promotion() {
    explore("key_pin_survives_del_set_during_promotion", || {
        get_vs_writer(cfg(PinKind::Key, Promote::Always), 1, true, &[None, Some(3)])
    });
}

#[test]
fn key_pin_survives_del_set_on_second_miss() {
    explore("key_pin_survives_del_set_on_second_miss", || {
        get_vs_writer(cfg(PinKind::Key, Promote::OnSecondMiss), 1, true, &[None, Some(3)])
    });
}

#[test]
fn promotion_without_clean_copy_survives_del_set() {
    explore("promotion_without_clean_copy_survives_del_set", || {
        let c = Config {
            keep_clean_copy: false,
            ..cfg(PinKind::Key, Promote::Always)
        };
        get_vs_writer(c, 1, true, &[None, Some(3)])
    });
}

// INCR promotes and re-dispatches; the entry pin then fails like the model's
// `proposed_fails_after_its_own_promotion`.
#[test]
#[should_panic(expected = "I5 violated")]
fn entry_pin_fails_after_its_own_promotion() {
    explore("entry_pin_fails_after_its_own_promotion", || {
        incr_vs_writer(cfg(PinKind::Entry, Promote::Never), 1, true, &[None, Some(3)], 1, &[(11, 3), (10, 3), (13, 13)]);
    });
}

#[test]
fn key_pin_protects_incr_from_cold_across_del_set() {
    explore("key_pin_protects_incr_from_cold_across_del_set", || {
        incr_vs_writer(cfg(PinKind::Key, Promote::Never), 1, true, &[None, Some(3)], 1, &[(11, 3), (10, 3), (13, 13)]);
    });
}

// ---- 3. INCR against SET on a hot key.

#[test]
fn key_pin_protects_incr() {
    explore("key_pin_protects_incr", || {
        incr_vs_writer(cfg(PinKind::Key, Promote::Never), 1, false, &[Some(2)], 1, &[(11, 2), (12, 12)]);
    });
}

// ---- 4. Client gone while its fetch is in flight.

#[test]
fn cancel_while_parked_leaks_nothing() {
    explore("cancel_while_parked_leaks_nothing", || {
        let s = setup(cfg(PinKind::Key, Promote::Always), 1, true);
        let gone = Arc::new(AtomicBool::new(false));
        let get = {
            let (s, gone) = (s.clone(), gone.clone());
            loom::thread::spawn(move || {
                let client = Client::new(usize::MAX);
                let got = match s.run_cancellable(&client, Cmd::Get(b"k"), Some(&gone)) {
                    Err(Error::Cancelled) => None,
                    r => val(&check(r).value),
                };
                assert_eq!(client.reply_bytes(), 0, "reply budget leaked");
                got
            })
        };
        let other = {
            let (s, gone) = (s.clone(), gone.clone());
            loom::thread::spawn(move || {
                gone.store(true, SeqCst);
                check(s.set(&Client::new(usize::MAX), b"k", b(2)));
            })
        };
        let got = get.join().unwrap();
        other.join().unwrap();
        assert!(matches!(got, None | Some(1) | Some(2)), "unexpected reply {got:?}");
        assert_eq!(now(&s, b"k"), Some(2), "lost update after a cancelled fetch");
        assert_no_leaks(&s);
    });
}

// ---- 5. The key is demoted again between promotion and re-dispatch.

fn demoted_repeatedly(floor: u64) -> (u64, u64) {
    let rounds = std::sync::Arc::new(AtomicUsize::new(0));
    let fallbacks = std::sync::Arc::new(AtomicUsize::new(0));
    let (r, f) = (rounds.clone(), fallbacks.clone());
    explore(&format!("demoted_repeatedly floor={floor}"), move || {
        let c = Config {
            max_rounds: 2,
            promote_floor: floor,
            ..cfg(PinKind::Key, Promote::Always)
        };
        let st = incr_vs_writer(c, 1, true, &[], 2, &[(11, 11)]);
        r.fetch_max(st.max_rounds as usize, SeqCst);
        f.fetch_add(st.fallbacks as usize, SeqCst);
    });
    let out = (rounds.load(SeqCst) as u64, fallbacks.load(SeqCst) as u64);
    eprintln!("[demoted_repeatedly floor={floor}] max rounds {}, executions reaching the fallback {}", out.0, out.1);
    out
}

#[test]
fn rounds_are_bounded_without_floor() {
    let (rounds, fallbacks) = demoted_repeatedly(0);
    assert!(rounds <= 2);
    assert!(fallbacks > 0, "expected some execution to exhaust its rounds");
}

#[test]
fn promotion_floor_avoids_the_fallback() {
    let (rounds, fallbacks) = demoted_repeatedly(1);
    assert!(rounds <= 2);
    assert_eq!(fallbacks, 0);
}

// ---- 6. New: fallback, multi-key atomicity, lock order.

#[test]
fn fallback_keeps_the_pin_across_the_read() {
    explore("fallback_keeps_the_pin_across_the_read", || {
        let c = Config {
            max_rounds: 1,
            ..cfg(PinKind::Key, Promote::Never)
        };
        incr_vs_writer(c, 1, true, &[Some(2)], 1, &[(11, 2), (12, 12)]);
    });
}

/// Two keys that land in different shards when `shards = 2`.
fn two_shard_keys() -> (&'static [u8], &'static [u8]) {
    let pick = |want: u64| -> &'static [u8] {
        let k = (0..).map(|i| format!("k{i}")).find(|k| hash_key(k.as_bytes()) >> 63 == want).unwrap();
        Box::leak(k.into_bytes().into_boxed_slice())
    };
    (pick(0), pick(1))
}

#[test]
fn mget_sees_one_moment() {
    let (a, bk) = two_shard_keys();
    explore("mget_sees_one_moment", move || {
        let c = Config {
            shards: 2,
            ..cfg(PinKind::Key, Promote::Never)
        };
        let s = Store::new(c);
        let client = Client::new(usize::MAX);
        s.mset(&client, &[(a, b(0)), (bk, b(0))]).unwrap();
        assert_eq!(s.demote(a), Demote::Done);
        let s = Arc::new(s);
        let reader = {
            let s = s.clone();
            loom::thread::spawn(move || {
                let client = Client::new(usize::MAX);
                let got = match &check(s.mget(&client, &[a, bk])).value {
                    Value::Multi(v) => v.iter().map(|x| x.as_ref().map(|x| x[0])).collect::<Vec<_>>(),
                    other => panic!("{other:?}"),
                };
                got
            })
        };
        let writer = {
            let s = s.clone();
            loom::thread::spawn(move || {
                check(s.mset(&Client::new(usize::MAX), &[(a, b(1)), (bk, b(1))]));
            })
        };
        let demoter = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.demote(bk);
            })
        };
        let got = reader.join().unwrap();
        writer.join().unwrap();
        demoter.join().unwrap();
        assert_eq!(got[0], got[1], "MGET saw half of an MSET: {got:?}");
        assert_no_leaks(&s);
    });
}

#[test]
fn mset_in_opposite_orders_does_not_deadlock() {
    let (a, bk) = two_shard_keys();
    explore("mset_in_opposite_orders_does_not_deadlock", move || {
        let c = Config {
            shards: 2,
            ..cfg(PinKind::Key, Promote::Never)
        };
        let s = Arc::new(Store::new(c));
        let t1 = {
            let s = s.clone();
            loom::thread::spawn(move || {
                check(s.mset(&Client::new(usize::MAX), &[(a, b(1)), (bk, b(1))]));
            })
        };
        check(s.mset(&Client::new(usize::MAX), &[(bk, b(2)), (a, b(2))]));
        t1.join().unwrap();
        assert_eq!(now(&s, a), now(&s, bk), "MSETs interleaved");
    });
}

// ---- 7. Milestone 3.5: cold-aware handlers (B) and the hybrid (C).

fn cold_aware(arch: Arch, promote: Promote) -> Config {
    Config {
        arch,
        ..cfg(PinKind::Key, promote)
    }
}

// The A window: a hot GET, a SET and a demoter. B has no pre-check, so
// there is no window between deciding "hot" and reading the value.
#[test]
fn b_hot_get_needs_no_pin() {
    explore("b_hot_get_needs_no_pin", || {
        get_vs_writer(cold_aware(Arch::B, Promote::Never), 1, false, &[Some(2)])
    });
}

// The GET captures (version, extent ref) and reads after DEL, SET and a
// demotion of the new value; it returns the value at the capture.
#[test]
fn b_get_linearizes_at_capture_across_del_set_demote() {
    explore("b_get_linearizes_at_capture_across_del_set_demote", || {
        get_vs_writer(cold_aware(Arch::B, Promote::Never), 1, true, &[None, Some(3)])
    });
}

#[test]
fn b_get_promotion_never_overwrites_a_newer_value() {
    explore("b_get_promotion_never_overwrites_a_newer_value", || {
        get_vs_writer(cold_aware(Arch::B, Promote::Always), 1, true, &[None, Some(3)])
    });
}

#[test]
fn b_incr_on_cold_key_across_del_set_demote() {
    explore("b_incr_on_cold_key_across_del_set_demote", || {
        incr_vs_writer(cold_aware(Arch::B, Promote::Never), 1, true, &[None, Some(3)], 1, &[(11, 3), (10, 3), (13, 13)]);
    });
}

#[test]
fn b_incr_on_hot_key_vs_set_and_demote() {
    explore("b_incr_on_hot_key_vs_set_and_demote", || {
        incr_vs_writer(cold_aware(Arch::B, Promote::Never), 1, false, &[Some(2)], 1, &[(11, 2), (12, 12)]);
    });
}

/// Demotion and promotion keep the version, so without writers an RMW on a
/// cold key never has to capture twice, even if a promoting GET and the
/// demoter move the key back and forth while it reads.
#[test]
fn b_demotion_alone_never_retries_an_rmw() {
    explore("b_demotion_alone_never_retries_an_rmw", || {
        let s = setup(cold_aware(Arch::B, Promote::Always), 1, true);
        let incr = {
            let s = s.clone();
            loom::thread::spawn(move || val(&check(s.incr(&Client::new(usize::MAX), b"k", 10)).value).unwrap())
        };
        let reader = {
            let s = s.clone();
            loom::thread::spawn(move || val(&check(s.get(&Client::new(usize::MAX), b"k")).value))
        };
        let demoter = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.demote(b"k");
                s.demote(b"k");
            })
        };
        let got = incr.join().unwrap();
        let read = reader.join().unwrap();
        demoter.join().unwrap();
        assert_eq!((got, now(&s, b"k")), (11, Some(11)), "lost or doubled INCR");
        assert!(matches!(read, Some(1) | Some(11)), "GET returned {read:?}");
        assert_eq!(s.stats().retries, 0, "an RMW retried without any write");
        assert_no_leaks(&s);
    });
}

/// Two INCRs on a cold key against a demoter: each applies exactly once.
#[test]
fn b_concurrent_incrs_apply_once_each() {
    explore("b_concurrent_incrs_apply_once_each", || {
        let s = setup(cold_aware(Arch::B, Promote::Never), 1, true);
        let incr = |by: i64| {
            let s = s.clone();
            loom::thread::spawn(move || val(&check(s.incr(&Client::new(usize::MAX), b"k", by)).value).unwrap())
        };
        let (a, b2) = (incr(10), incr(100));
        let demoter = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.demote(b"k");
            })
        };
        let mut got = [a.join().unwrap(), b2.join().unwrap()];
        demoter.join().unwrap();
        got.sort();
        assert!(got == [11, 111] || got == [101, 111], "replies {got:?}");
        assert_eq!(now(&s, b"k"), Some(111), "an INCR was lost or applied twice");
        assert_no_leaks(&s);
    });
}

#[test]
fn b_mget_snapshot_is_one_moment() {
    let (a, bk) = two_shard_keys();
    explore("b_mget_snapshot_is_one_moment", move || mget_vs_mset(cold_aware(Arch::B, Promote::Never), a, bk));
}

#[test]
fn c_mget_snapshot_is_one_moment() {
    let (a, bk) = two_shard_keys();
    explore("c_mget_snapshot_is_one_moment", move || mget_vs_mset(cold_aware(Arch::C, Promote::Never), a, bk));
}

/// MGET over a cold and a hot key in two shards, against an MSET of both
/// and a demotion of the hot one.
fn mget_vs_mset(c: Config, a: &'static [u8], bk: &'static [u8]) {
    let c = Config { shards: 2, ..c };
    let s = Store::new(c);
    let client = Client::new(usize::MAX);
    s.mset(&client, &[(a, b(0)), (bk, b(0))]).unwrap();
    assert_eq!(s.demote(a), Demote::Done);
    let s = Arc::new(s);
    let reader = {
        let s = s.clone();
        loom::thread::spawn(move || match &check(s.mget(&Client::new(usize::MAX), &[a, bk])).value {
            Value::Multi(v) => v.iter().map(|x| x.as_ref().map(|x| x[0])).collect::<Vec<_>>(),
            other => panic!("{other:?}"),
        })
    };
    let writer = {
        let s = s.clone();
        loom::thread::spawn(move || {
            check(s.mset(&Client::new(usize::MAX), &[(a, b(1)), (bk, b(1))]));
        })
    };
    let demoter = {
        let s = s.clone();
        loom::thread::spawn(move || {
            s.demote(bk);
        })
    };
    let got = reader.join().unwrap();
    writer.join().unwrap();
    demoter.join().unwrap();
    assert_eq!(got[0], got[1], "MGET saw half of an MSET: {got:?}");
    assert_no_leaks(&s);
}

#[test]
fn b_mset_in_opposite_orders_does_not_deadlock() {
    let (a, bk) = two_shard_keys();
    explore("b_mset_in_opposite_orders_does_not_deadlock", move || {
        let c = Config {
            shards: 2,
            ..cold_aware(Arch::B, Promote::Never)
        };
        let s = Arc::new(Store::new(c));
        let t1 = {
            let s = s.clone();
            loom::thread::spawn(move || {
                check(s.mset(&Client::new(usize::MAX), &[(a, b(1)), (bk, b(1))]));
            })
        };
        check(s.mset(&Client::new(usize::MAX), &[(bk, b(2)), (a, b(2))]));
        t1.join().unwrap();
        assert_eq!(now(&s, a), now(&s, bk), "MSETs interleaved");
    });
}

#[test]
fn b_cancel_during_cold_read_leaks_nothing() {
    explore("b_cancel_during_cold_read_leaks_nothing", || {
        let s = setup(cold_aware(Arch::B, Promote::Always), 1, true);
        let gone = Arc::new(AtomicBool::new(false));
        let get = {
            let (s, gone) = (s.clone(), gone.clone());
            loom::thread::spawn(move || {
                let client = Client::new(usize::MAX);
                let got = match s.run_cancellable(&client, Cmd::Get(b"k"), Some(&gone)) {
                    Err(Error::Cancelled) => None,
                    r => val(&check(r).value),
                };
                assert_eq!(client.reply_bytes(), 0, "reply budget leaked");
                got
            })
        };
        let other = {
            let (s, gone) = (s.clone(), gone.clone());
            loom::thread::spawn(move || {
                gone.store(true, SeqCst);
                check(s.set(&Client::new(usize::MAX), b"k", b(2)));
            })
        };
        let got = get.join().unwrap();
        other.join().unwrap();
        assert!(matches!(got, None | Some(1) | Some(2)), "unexpected reply {got:?}");
        assert_eq!(now(&s, b"k"), Some(2), "lost update after a cancelled read");
        assert_no_leaks(&s);
    });
}

/// C with `max_rounds = 1` pins before its first capture, so a write and a
/// demotion during the read cannot make it capture again. Without the pin
/// (`mut_c_skip_pin`) the key can be cold with a new version at the check.
#[test]
fn c_pinned_rmw_captures_at_most_once() {
    let captures = std::sync::Arc::new(AtomicUsize::new(0));
    let seen = captures.clone();
    explore("c_pinned_rmw_captures_at_most_once", move || {
        let c = Config {
            max_rounds: 1,
            ..cold_aware(Arch::C, Promote::Never)
        };
        let st = incr_vs_writer(c, 1, true, &[Some(2)], 1, &[(11, 2), (12, 12)]);
        seen.fetch_max(st.max_rounds as usize, SeqCst);
        assert!(st.max_rounds <= 1, "C captured {} times", st.max_rounds);
    });
    eprintln!("[c_pinned_rmw_captures_at_most_once] max captures {}", captures.load(SeqCst));
}

/// The most captures one INCR needs while a writer writes twice and the
/// demoter demotes twice. B retries once per write-and-demote; C stops at
/// `max_rounds`.
fn rmw_captures(arch: Arch) -> usize {
    let captures = std::sync::Arc::new(AtomicUsize::new(0));
    let seen = captures.clone();
    explore(&format!("rmw_captures {arch:?}"), move || {
        let c = Config {
            max_rounds: 2,
            ..cold_aware(arch, Promote::Never)
        };
        let st = incr_vs_writer(c, 1, true, &[Some(2), Some(3)], 2, &[(11, 3), (12, 3), (13, 13)]);
        seen.fetch_max(st.max_rounds as usize, SeqCst);
    });
    let n = captures.load(SeqCst);
    eprintln!("[rmw_captures {arch:?}] max captures by one INCR: {n}");
    n
}

#[test]
fn b_rmw_captures_grow_with_write_demote_cycles() {
    assert!(rmw_captures(Arch::B) >= 2, "expected an execution that captures twice");
}

#[test]
fn c_rmw_captures_are_bounded() {
    assert!(rmw_captures(Arch::C) <= 2);
}

// ---- 8. Milestone 3.6: A-style and C-style commands on one store.

const A: Arch = Arch::A;
const C: Arch = Arch::C;

/// A store whose GET, SET, DEL, INCR, APPEND, MGET and MSET run the given
/// protocols.
fn mixed(table: [Arch; 7], promote: Promote) -> Config {
    Config {
        arch: Arch::Mixed,
        mixed: table,
        ..cfg(PinKind::Key, promote)
    }
}

/// A's pinned GET on a hot key, a C-style SET and the demoter: the pin must
/// keep the key hot between the pre-check and the handler, whoever writes.
#[test]
fn mixed_a_get_vs_c_set_and_demote() {
    explore("mixed_a_get_vs_c_set_and_demote", || {
        get_vs_writer(mixed([A, C, C, C, C, C, C], Promote::Never), 1, false, &[Some(2)])
    });
}

/// A's GET on a cold key (fetch, install, direct reply) against C-style DEL
/// and SET and a demotion of the new value.
#[test]
fn mixed_a_get_vs_c_del_set_demote() {
    explore("mixed_a_get_vs_c_del_set_demote", || {
        get_vs_writer(mixed([A, C, C, C, C, C, C], Promote::Always), 1, true, &[None, Some(3)])
    });
}

/// C's captured GET against A-style DEL and SET (which pin) and a demotion.
#[test]
fn mixed_c_get_vs_a_del_set_demote() {
    explore("mixed_c_get_vs_a_del_set_demote", || {
        get_vs_writer(mixed([C, A, A, A, A, A, A], Promote::Always), 1, true, &[None, Some(3)])
    });
}

#[test]
fn mixed_a_incr_vs_c_del_set_demote() {
    explore("mixed_a_incr_vs_c_del_set_demote", || {
        incr_vs_writer(mixed([C, C, C, A, C, C, C], Promote::Never), 1, true, &[None, Some(3)], 1, &[(11, 3), (10, 3), (13, 13)]);
    });
}

/// A's pinned fallback (`max_rounds = 1`) against a C-style SET and the
/// demoter.
#[test]
fn mixed_a_fallback_vs_c_set_and_demote() {
    explore("mixed_a_fallback_vs_c_set_and_demote", || {
        let c = Config {
            max_rounds: 1,
            ..mixed([C, C, C, A, C, C, C], Promote::Never)
        };
        incr_vs_writer(c, 1, true, &[Some(2)], 1, &[(11, 2), (12, 12)]);
    });
}

/// C's INCR with `max_rounds = 1` pins before its first capture, even when
/// the store's own `arch` is `Mixed` and the writer is A-style.
#[test]
fn mixed_c_rmw_pins_against_a_writer() {
    let captures = std::sync::Arc::new(AtomicUsize::new(0));
    let seen = captures.clone();
    explore("mixed_c_rmw_pins_against_a_writer", move || {
        let c = Config {
            max_rounds: 1,
            ..mixed([A, A, A, C, A, A, A], Promote::Never)
        };
        let st = incr_vs_writer(c, 1, true, &[Some(2)], 1, &[(11, 2), (12, 12)]);
        seen.fetch_max(st.max_rounds as usize, SeqCst);
        assert!(st.max_rounds <= 1, "C captured {} times", st.max_rounds);
    });
    eprintln!("[mixed_c_rmw_pins_against_a_writer] max captures {}", captures.load(SeqCst));
}

/// An A-style and a C-style INCR on one cold key, and the demoter: each
/// applies exactly once.
#[test]
fn mixed_a_and_c_incrs_apply_once_each() {
    explore("mixed_a_and_c_incrs_apply_once_each", || {
        let s = setup(mixed([A; 7], Promote::Never), 1, true);
        let incr = |arch: Arch, by: i64| {
            let s = s.clone();
            loom::thread::spawn(move || val(&check(s.run_as(&Client::new(usize::MAX), arch, Cmd::Incr(b"k", by), None)).value).unwrap())
        };
        let (a, c2) = (incr(A, 10), incr(C, 100));
        let demoter = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.demote(b"k");
            })
        };
        let mut got = [a.join().unwrap(), c2.join().unwrap()];
        demoter.join().unwrap();
        got.sort();
        assert!(got == [11, 111] || got == [101, 111], "replies {got:?}");
        assert_eq!(now(&s, b"k"), Some(111), "an INCR was lost or applied twice");
        assert_no_leaks(&s);
    });
}

#[test]
fn mixed_a_mget_vs_c_mset() {
    let (a, bk) = two_shard_keys();
    explore("mixed_a_mget_vs_c_mset", move || mget_vs_mset(mixed([C, C, C, C, C, A, C], Promote::Never), a, bk));
}

#[test]
fn mixed_c_mget_vs_a_mset() {
    let (a, bk) = two_shard_keys();
    explore("mixed_c_mget_vs_a_mset", move || mget_vs_mset(mixed([A, A, A, A, A, C, A], Promote::Never), a, bk));
}

/// A cancelled cold GET of one protocol while the other protocol writes:
/// no reply bytes, refs or pins are left, and the write is kept.
fn mixed_cancel(get: Arch, write: Arch) {
    let s = setup(mixed([write; 7], Promote::Always), 1, true);
    let gone = Arc::new(AtomicBool::new(false));
    let reader = {
        let (s, gone) = (s.clone(), gone.clone());
        loom::thread::spawn(move || {
            let client = Client::new(usize::MAX);
            let got = match s.run_as(&client, get, Cmd::Get(b"k"), Some(&gone)) {
                Err(Error::Cancelled) => None,
                r => val(&check(r).value),
            };
            assert_eq!(client.reply_bytes(), 0, "reply budget leaked");
            got
        })
    };
    let other = {
        let (s, gone) = (s.clone(), gone.clone());
        loom::thread::spawn(move || {
            gone.store(true, SeqCst);
            check(s.set(&Client::new(usize::MAX), b"k", b(2)));
        })
    };
    let got = reader.join().unwrap();
    other.join().unwrap();
    assert!(matches!(got, None | Some(1) | Some(2)), "unexpected reply {got:?}");
    assert_eq!(now(&s, b"k"), Some(2), "lost update after a cancelled read");
    s.reap_retained();
    assert_eq!(s.reply_budget().used(), 0, "global charge leaked");
    assert_no_leaks(&s);
}

#[test]
fn mixed_cancel_a_read_vs_c_write() {
    explore("mixed_cancel_a_read_vs_c_write", || mixed_cancel(A, C));
}

#[test]
fn mixed_cancel_c_read_vs_a_write() {
    explore("mixed_cancel_c_read_vs_a_write", || mixed_cancel(C, A));
}
