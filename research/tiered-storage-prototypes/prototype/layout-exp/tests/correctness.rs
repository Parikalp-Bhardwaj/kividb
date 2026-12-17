//! The same checks for every tiered layout: what architecture C needs from
//! the index, and that extent refs balance.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

use layout_exp::{with_layout, Bytes, Found, Layout, Store, NAMES};

fn b(s: &str) -> Bytes {
    s.as_bytes().into()
}

fn tiered() -> impl Iterator<Item = &'static str> {
    NAMES.into_iter().filter(|n| *n != "plain")
}

/// Versions as architecture C sees them: the version a value is demoted
/// with. Lazy layouts have none before that.
fn demoted_ver<L: Layout>(s: &Store<L>, key: &[u8]) -> u64 {
    assert!(s.demote(key, 0, 0));
    s.version(key).unwrap()
}

fn basics<L: Layout>() {
    let s = Store::<L>::default();
    assert!(s.get(b"k").is_none());
    s.set(b"k", b("v1"));
    assert_eq!(s.get(b"k").unwrap(), b("v1"));
    assert_eq!(s.state(b"k"), Some((false, false)));

    assert!(s.demote(b"k", 0, 0));
    assert_eq!(s.state(b"k"), Some((true, true)), "{}", L::NAME);
    let v1 = s.version(b"k").unwrap();
    assert_eq!(s.get(b"k").unwrap(), b("v1"));
    assert!(!s.demote(b"k", 0, 0), "a cold key is not demoted again");

    // Promotion with a clean copy keeps the version and the extent.
    assert_eq!(s.get_promote(b"k", true, 5).unwrap(), b("v1"));
    assert_eq!(s.state(b"k"), Some((false, true)), "{}", L::NAME);
    assert_eq!(s.version(b"k"), Some(v1));
    assert_eq!(s.tier.live(), (1, 1), "{}: the index owns the clean copy's one ref", L::NAME);

    // Inside the promotion floor nothing is demoted; after it, dropping
    // the bytes is enough and the version stays.
    assert!(!s.demote(b"k", 6, 10));
    assert!(s.demote(b"k", 20, 10));
    assert_eq!(s.state(b"k"), Some((true, true)));
    assert_eq!(s.version(b"k"), Some(v1));
    assert_eq!(s.tier.live(), (1, 1));

    // Promotion without a clean copy releases the extent, keeps the version,
    // and demoting again writes a record with that same version.
    assert_eq!(s.get_promote(b"k", false, 30).unwrap(), b("v1"));
    assert_eq!(s.state(b"k"), Some((false, false)));
    assert_eq!(s.tier.live(), (0, 0));
    assert!(s.demote(b"k", 100, 10));
    assert_eq!(s.version(b"k"), Some(v1), "{}: demotion changed the version", L::NAME);
    assert_eq!(s.get(b"k").unwrap(), b("v1"));

    // A write over a cold key releases its extent.
    s.set(b"k", b("v2"));
    assert_eq!(s.tier.live(), (0, 0), "{}", L::NAME);
    assert_eq!(s.get(b"k").unwrap(), b("v2"));
    let v2 = demoted_ver(&s, b"k");
    assert!(v2 > v1);

    // DEL of a cold key releases it; a re-created key's version is larger.
    assert!(s.del(b"k"));
    assert!(!s.del(b"k"));
    assert_eq!(s.tier.live(), (0, 0));
    assert!(s.get(b"k").is_none());
    s.set(b"k", b("v3"));
    let v3 = demoted_ver(&s, b"k");
    assert!(v3 > v2, "{}: {v3} after {v2}", L::NAME);

    // DEL of a clean copy releases it too.
    s.get_promote(b"k", true, 200);
    assert!(s.del(b"k"));
    assert_eq!(s.tier.live(), (0, 0), "{}", L::NAME);
}

/// A capture holds its record across DEL, re-create and demotion of the
/// key: the read returns the value at the capture, and no other key or
/// version can take its extent id meanwhile.
fn capture_survives_del_recreate<L: Layout>() {
    let s = Store::<L>::default();
    s.set(b"k", b("old"));
    s.demote(b"k", 0, 0);
    let Found::Cold(c) = s.capture(b"k") else { panic!("not cold") };
    s.del(b"k");
    s.set(b"k", b("new"));
    assert!(s.demote(b"k", 0, 0));
    let Found::Cold(c2) = s.capture(b"k") else { panic!("not cold") };
    assert_ne!(c.ext, c2.ext, "{}: extent id reused while held", L::NAME);
    assert!(c2.ver > c.ver);
    assert_eq!(s.tier.read(c.ext, b"k", c.ver), b("old"));
    s.tier.release(c.ext);
    s.tier.release(c2.ext);
    // A promotion with a stale capture must not install old bytes.
    let Found::Cold(c3) = s.capture(b"k") else { panic!() };
    s.set(b"k", b("newer"));
    assert!(s.demote(b"k", 0, 0));
    let stale = s.tier.read(c3.ext, b"k", c3.ver);
    assert_eq!(stale, b("new"));
    s.tier.release(c3.ext);
    assert_eq!(s.get(b"k").unwrap(), b("newer"));
}

/// D4 refuses to install a record for a value overwritten during D2, even
/// with equal bytes.
fn demotion_aborts_on_change<L: Layout>() {
    let s = Store::<L>::default();
    s.set(b"k", b("same"));
    assert!(!s.demote_racing(b"k", 0, 0, || s.set(b"k", b("same"))));
    assert_eq!(s.state(b"k"), Some((false, false)));
    assert_eq!(s.tier.live(), (0, 0), "{}", L::NAME);

    let round_trip = || {
        assert!(s.demote(b"k", 0, 0));
        s.get_promote(b"k", false, 1).unwrap();
    };
    // Eager layouts compare versions: the round trip kept the version, so
    // the record still holds the key's current write and may be installed.
    // Lazy layouts compare the `Arc` and refuse. Both are correct.
    let installed = s.demote_racing(b"k", 0, 0, round_trip);
    assert_eq!(installed, L::EAGER_VERSION, "{}", L::NAME);
    if installed {
        assert_eq!(s.get_promote(b"k", false, 2).unwrap(), b("same"));
    }
    assert_eq!(s.state(b"k"), Some((false, false)));
    assert_eq!(s.tier.live(), (0, 0), "{}", L::NAME);
    assert!(s.demote(b"k", 9, 0));
    assert_eq!(s.get(b"k").unwrap(), b("same"));
}

/// Writers, demoters, promoting readers and deleters on a few keys. Every
/// GET returns some value written to that key; at the end, deleting every
/// key leaves no extent alive.
fn stress<L: Layout>() {
    let s = Arc::new(Store::<L>::default());
    let stop = Arc::new(AtomicBool::new(false));
    let keys: Vec<Vec<u8>> = (0..8).map(|i| format!("key{i}").into_bytes()).collect();
    let keys = Arc::new(keys);
    let mut handles = Vec::new();
    for t in 0..4u64 {
        let (s, stop, keys) = (s.clone(), stop.clone(), keys.clone());
        handles.push(std::thread::spawn(move || {
            let mut x = t * 7919 + 1;
            let mut n = 0u32;
            while !stop.load(Relaxed) || n < 20_000 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                n += 1;
                let k = &keys[(x % 8) as usize];
                match (x >> 8) % 6 {
                    0 => s.set(k, format!("{}:{t}:{n}", String::from_utf8_lossy(k)).into_bytes().into()),
                    1 => {
                        s.demote(k, n, (x >> 20) as u32 % 3);
                    }
                    2 => {
                        if let Some(v) = s.get_promote(k, x & 1 == 0, n) {
                            assert!(v.starts_with(k), "{}: {k:?} read {v:?}", L::NAME);
                        }
                    }
                    3 if x % 50 == 0 => {
                        s.del(k);
                    }
                    _ => {
                        if let Some(v) = s.get(k) {
                            assert!(v.starts_with(k), "{}: {k:?} read {v:?}", L::NAME);
                        }
                    }
                }
                if n >= 200_000 {
                    break;
                }
            }
        }));
    }
    std::thread::sleep(std::time::Duration::from_millis(300));
    stop.store(true, Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    for k in keys.iter() {
        s.del(k);
    }
    assert_eq!(s.tier.live(), (0, 0), "{}: extents leaked", L::NAME);
    assert!(s.is_empty());
}

#[test]
fn every_layout_supports_architecture_c() {
    for name in tiered() {
        with_layout!(name, S => {
            fn run<L: Layout>(_: fn() -> Store<L>) {
                basics::<L>();
                capture_survives_del_recreate::<L>();
                demotion_aborts_on_change::<L>();
            }
            run(S::default);
        });
    }
}

#[test]
fn every_layout_survives_concurrent_tiering() {
    for name in tiered() {
        with_layout!(name, S => {
            fn run<L: Layout>(_: fn() -> Store<L>) {
                stress::<L>();
            }
            run(S::default);
        });
    }
}

#[test]
fn plain_store_works() {
    with_layout!("plain", S => {
        let s = S::default();
        s.set(b"a", b("1"));
        assert_eq!(s.get(b"a").unwrap(), b("1"));
        assert!(!s.demote(b"a", 0, 0));
        assert!(s.del(b"a"));
    });
}
