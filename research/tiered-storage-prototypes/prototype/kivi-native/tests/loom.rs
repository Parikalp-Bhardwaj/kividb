//! Loom models: shard locks, the extent table and the pin table are Loom's,
//! so every interleaving of lock acquisitions is explored. The entry's
//! holder word is a plain std atomic (not modelled for weak memory).
//!
//!   RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 cargo test --offline --release --test loom
#![cfg(all(loom, feature = "tier"))]

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use kivi_native::{Config, Demote, Revalidate, Store};

const FAR: u64 = 4_000_000_000_000;

fn store(mode: Revalidate, max_rounds: u32) -> Arc<Store> {
    Arc::new(Store::new(Config {
        shards: 2,
        revalidate: mode,
        max_rounds,
        ..Config::default()
    }))
}

fn cold(s: &Store, key: &[u8], val: &[u8], ttl: bool) {
    if ttl {
        s.set_ex(key, val, FAR);
    } else {
        s.set(key, val);
    }
    assert_eq!(s.demote(key), Demote::Done);
}

fn model(name: &'static str, f: impl Fn() + Sync + Send + 'static) {
    let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = runs.clone();
    let guard = Done(name, runs);
    loom::model(move || {
        counted.fetch_add(1, Relaxed);
        f();
    });
    drop(guard);
}

/// Prints the execution count even when the model panics.
struct Done(&'static str, Arc<std::sync::atomic::AtomicUsize>);

impl Drop for Done {
    fn drop(&mut self) {
        eprintln!("loom {}: {} executions", self.0, self.1.load(Relaxed));
    }
}

fn get(s: &Store, key: &[u8]) -> Option<String> {
    s.get(key).unwrap().map(|v| String::from_utf8(v).unwrap())
}

fn incr_vs_ttl_change(mode: Revalidate) {
    model("incr_vs_ttl_change", move || {
        let s = store(mode, 1);
        cold(&s, b"n", b"1", true);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.expire_at(b"n", FAR + 1);
                s.persist(b"n");
            })
        };
        let r = s.incr(b"n");
        t.join().unwrap();
        assert_eq!(r, Ok(2), "captured {}", s.stats.captures.load(Relaxed));
        assert_eq!(get(&s, b"n").as_deref(), Some("2"));
        assert_eq!(s.ttl(b"n"), None);
        s.assert_no_leaks();
    });
}

#[test]
fn pinned_incr_vs_expire_and_persist_value_identity() {
    incr_vs_ttl_change(Revalidate::Value);
}

#[test]
#[should_panic(expected = "Unbounded")]
fn pinned_incr_vs_expire_and_persist_entry_identity_breaks_the_bound() {
    incr_vs_ttl_change(Revalidate::Entry);
}

#[test]
fn incr_vs_set_applies_once() {
    model("incr_vs_set_applies_once", || {
        let s = store(Revalidate::Value, 2);
        cold(&s, b"n", b"1", false);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || s.set(b"n", b"10"))
        };
        let r = s.incr(b"n").unwrap();
        t.join().unwrap();
        let end = get(&s, b"n").unwrap();
        assert!(
            matches!((r, end.as_str()), (2, "10") | (11, "11")),
            "{r} {end}"
        );
        s.assert_no_leaks();
    });
}

#[test]
fn incr_vs_del_and_demote() {
    model("incr_vs_del_and_demote", || {
        let s = store(Revalidate::Value, 2);
        cold(&s, b"n", b"1", false);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.del(b"n");
                s.demote(b"n");
            })
        };
        let r = s.incr(b"n").unwrap();
        t.join().unwrap();
        let end = get(&s, b"n");
        assert!(
            matches!((r, end.as_deref()), (2, None) | (1, Some("1"))),
            "{r} {end:?}"
        );
        s.assert_no_leaks();
    });
}

#[test]
fn incr_vs_promote_and_redemote_applies_once() {
    model("incr_vs_promote_and_redemote_applies_once", || {
        let s = store(Revalidate::Value, 2);
        cold(&s, b"n", b"1", false);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || {
                let _ = s.promote(b"n", false, 0);
                s.demote(b"n");
            })
        };
        let r = s.incr(b"n").unwrap();
        t.join().unwrap();
        assert_eq!(r, 2);
        assert_eq!(get(&s, b"n").as_deref(), Some("2"));
        s.assert_no_leaks();
    });
}

#[test]
fn cold_get_vs_del_set_demote() {
    model("cold_get_vs_del_set_demote", || {
        let s = store(Revalidate::Value, 2);
        cold(&s, b"k", b"v1", false);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || {
                s.del(b"k");
                s.set(b"k", b"v2");
                s.demote(b"k");
            })
        };
        let seen = get(&s, b"k");
        t.join().unwrap();
        assert!(
            matches!(seen.as_deref(), None | Some("v1") | Some("v2")),
            "{seen:?}"
        );
        assert_eq!(get(&s, b"k").as_deref(), Some("v2"));
        s.assert_no_leaks();
    });
}

#[test]
fn demote_vs_set_never_loses_the_write() {
    model("demote_vs_set_never_loses_the_write", || {
        let s = store(Revalidate::Value, 2);
        s.set(b"k", b"v1");
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || s.set(b"k", b"v2"))
        };
        s.demote(b"k");
        t.join().unwrap();
        assert_eq!(get(&s, b"k").as_deref(), Some("v2"));
        s.assert_no_leaks();
    });
}

#[test]
fn demote_vs_expire_keeps_value_and_ttl() {
    model("demote_vs_expire_keeps_value_and_ttl", || {
        let s = store(Revalidate::Value, 2);
        s.set_ex(b"k", b"v", FAR);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || s.expire_at(b"k", FAR + 1))
        };
        s.demote(b"k");
        t.join().unwrap();
        assert_eq!(get(&s, b"k").as_deref(), Some("v"));
        assert_eq!(s.ttl(b"k"), Some(FAR + 1));
        s.assert_no_leaks();
    });
}

#[test]
fn rename_onto_a_pinned_rmw_key_is_refused_or_ordered() {
    model("rename_onto_a_pinned_rmw_key_is_refused_or_ordered", || {
        let s = store(Revalidate::Value, 1);
        cold(&s, b"dst", b"5", false);
        cold(&s, b"src", b"100", false);
        let t = {
            let s = s.clone();
            loom::thread::spawn(move || s.rename(b"src", b"dst"))
        };
        let r = s.incr(b"dst").unwrap();
        let renamed = t.join().unwrap();
        let end = get(&s, b"dst").unwrap();
        match renamed {
            Ok(()) => assert!(
                matches!((r, end.as_str()), (6, "100") | (101, "101")),
                "{r} {end}"
            ),
            Err(_) => assert_eq!((r, end.as_str()), (6, "6")),
        }
        s.assert_no_leaks();
    });
}
