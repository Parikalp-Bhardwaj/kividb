#![cfg(all(not(loom), feature = "tier"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use kivi_native::{Config, Demote, Error, Order, RecordCheck, Store, Tier, clock};

const FAR: u64 = 4_000_000_000_000;

fn store() -> Store {
    Store::new(Config {
        shards: 4,
        propagate: true,
        ..Config::default()
    })
}

fn v(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

#[test]
fn get_set_del_hot_and_cold() {
    let s = store();
    assert_eq!(s.get(b"k").unwrap(), None);
    s.set(b"k", b"one");
    assert_eq!(s.get(b"k").unwrap(), v("one"));
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert_eq!(s.demote(b"k"), Demote::AlreadyCold);
    assert_eq!(s.is_cold(b"k"), Some(true));
    assert_eq!(s.get(b"k").unwrap(), v("one"));
    s.set(b"k", b"two");
    assert_eq!(s.is_cold(b"k"), Some(false));
    assert_eq!(s.get(b"k").unwrap(), v("two"));
    s.assert_no_leaks();
    assert_eq!(
        s.tier().live().0,
        0,
        "SET over a cold key released its extent"
    );
    s.demote(b"k");
    assert!(s.del(b"k"));
    assert!(!s.del(b"k"));
    assert_eq!(s.get(b"k").unwrap(), None);
    s.assert_no_leaks();
    assert_eq!(s.demote(b"k"), Demote::Absent);
}

#[test]
fn incr_hot_cold_and_errors() {
    let s = store();
    assert_eq!(s.incr(b"n").unwrap(), 1);
    s.set(b"n", b"41");
    s.demote(b"n");
    assert_eq!(s.incr(b"n").unwrap(), 42);
    assert_eq!(s.is_cold(b"n"), Some(false));
    s.set(b"x", b"abc");
    s.demote(b"x");
    assert_eq!(s.incr(b"x"), Err(Error::NotInteger));
    assert_eq!(s.get(b"x").unwrap(), v("abc"));
    s.set(b"m", i64::MAX.to_string().as_bytes());
    assert_eq!(s.incr(b"m"), Err(Error::NotInteger));
    s.assert_no_leaks();
}

#[test]
fn ttl_survives_demotion_and_promotion_and_expiry_hides_cold_keys() {
    let s = store();
    s.set_ex(b"t", b"val", FAR);
    s.demote(b"t");
    assert_eq!(s.ttl(b"t"), Some(FAR));
    assert!(s.expire_at(b"t", FAR + 1));
    assert_eq!(s.ttl(b"t"), Some(FAR + 1));
    assert!(s.promote(b"t", false, 0).unwrap());
    assert_eq!(s.ttl(b"t"), Some(FAR + 1));
    assert!(s.persist(b"t"));
    assert_eq!(s.ttl(b"t"), None);
    assert!(!s.persist(b"t"));
    s.demote(b"t");
    assert!(s.expire_at(b"t", clock::now() - 1));
    assert_eq!(s.get(b"t").unwrap(), None);
    assert_eq!(
        s.incr(b"t").unwrap(),
        1,
        "INCR of an expired cold key starts from 0"
    );
    s.assert_no_leaks();
}

#[test]
fn incr_keeps_the_ttl_set_clears_it() {
    let s = store();
    s.set_ex(b"n", b"1", FAR);
    s.demote(b"n");
    s.incr(b"n").unwrap();
    assert_eq!(s.ttl(b"n"), Some(FAR));
    s.set(b"n", b"5");
    assert_eq!(s.ttl(b"n"), None);
}

#[test]
fn rename_and_copy_hot_and_cold() {
    let s = store();
    for cold in [false, true] {
        s.flushdb();
        s.set_ex(b"a", b"va", FAR);
        if cold {
            s.demote(b"a");
        }
        s.rename(b"a", b"b").unwrap();
        assert_eq!(s.get(b"a").unwrap(), None);
        assert_eq!(s.get(b"b").unwrap(), v("va"));
        assert_eq!(s.ttl(b"b"), Some(FAR));
        assert_eq!(s.is_cold(b"b"), Some(cold));
        assert_eq!(s.rename(b"a", b"c"), Err(Error::NoSuchKey));
        assert!(s.copy(b"b", b"c", false).unwrap());
        assert!(!s.copy(b"b", b"c", false).unwrap());
        assert_eq!(s.get(b"c").unwrap(), v("va"));
        assert_eq!(s.ttl(b"c"), Some(FAR));
        s.set(b"d", b"old");
        assert!(s.copy(b"b", b"d", true).unwrap());
        assert_eq!(s.get(b"d").unwrap(), v("va"));
        s.assert_no_leaks();
    }
    s.flushdb();
    s.assert_no_leaks();
    assert_eq!(s.tier().live().0, 0);
}

#[test]
fn getdel_and_getset_both_orders() {
    for order in [Order::WriteFirst, Order::CaptureFirst] {
        let s = store();
        s.set(b"k", b"v1");
        s.demote(b"k");
        assert_eq!(s.getset(b"k", b"v2", order).unwrap(), v("v1"));
        assert_eq!(s.getset(b"k", b"v3", order).unwrap(), v("v2"));
        s.demote(b"k");
        assert_eq!(s.getdel(b"k", order).unwrap(), v("v3"));
        assert_eq!(s.getdel(b"k", order).unwrap(), None);
        assert_eq!(s.getset(b"k", b"v4", order).unwrap(), None);
        s.assert_no_leaks();
    }
}

#[test]
fn clean_copy_is_reused_and_dropped_by_a_write() {
    let s = store();
    s.set(b"k", &[7u8; 128]);
    s.demote(b"k");
    let ext = s.room(b"k").unwrap().ext;
    let written = s.tier().disk_bytes().0;
    assert!(s.promote(b"k", true, 9).unwrap());
    assert_eq!(s.is_cold(b"k"), Some(false));
    assert_eq!(s.room(b"k").unwrap().ext, ext);
    assert_eq!(s.room(b"k").unwrap().word, 9);
    assert_eq!(s.get(b"k").unwrap().unwrap(), vec![7u8; 128]);
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert_eq!(
        s.tier().disk_bytes().0,
        written,
        "a clean copy is demoted without a write"
    );
    assert_eq!(s.room(b"k").unwrap().ext, ext);
    s.promote(b"k", true, 1).unwrap();
    s.set(b"k", &[8u8; 128]);
    assert_eq!(s.room(b"k"), None, "a write drops the tier room");
    s.assert_no_leaks();
    assert_eq!(s.tier().live().0, 0);
}

#[test]
fn long_keys_with_ttl_and_tier_room() {
    let s = store();
    let key = vec![b'L'; 300];
    s.set_ex(&key, b"long", FAR);
    s.demote(&key);
    assert_eq!(s.get(&key).unwrap(), v("long"));
    s.promote(&key, true, 3).unwrap();
    assert_eq!(s.get(&key).unwrap(), v("long"));
    assert_eq!(s.ttl(&key), Some(FAR));
    assert!(s.persist(&key));
    s.demote(&key);
    assert_eq!(s.incr(&key), Err(Error::NotInteger));
    s.assert_no_leaks();
}

#[test]
fn in_place_write_keeps_the_entry_and_a_hold_forces_a_new_one() {
    let s = store();
    s.set(b"k", b"aaaa");
    let id = s.entry_id(b"k");
    s.set(b"k", b"bbbb");
    assert_eq!(
        s.entry_id(b"k"),
        id,
        "same class, only the table holds it: in place"
    );
    let held = s.hold(b"k").unwrap();
    s.set(b"k", b"cccc");
    assert_ne!(s.entry_id(b"k"), Some(held.id()));
    drop(held);
}

#[test]
fn file_tier_round_trip() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let path = dir.join(format!("kivi-native-{}.dat", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let tier = Tier::file(&path, RecordCheck::Extent).unwrap();
    let s = Store::with_tier(
        Config {
            shards: 4,
            ..Config::default()
        },
        tier,
    );
    for i in 0..200u32 {
        let k = format!("key:{i}");
        s.set(k.as_bytes(), format!("value-{i}").repeat(10).as_bytes());
        assert_eq!(s.demote(k.as_bytes()), Demote::Done);
    }
    for i in 0..200u32 {
        let k = format!("key:{i}");
        assert_eq!(
            s.get(k.as_bytes()).unwrap(),
            Some(format!("value-{i}").repeat(10).into_bytes())
        );
    }
    s.tier().fail_reads(1);
    assert_eq!(s.get(b"key:3"), Err(Error::Io));
    s.flushdb();
    s.assert_no_leaks();
    drop(s);
    assert!(!path.exists());
}

#[test]
fn concurrent_commands_balance_refs_and_count_every_incr() {
    let s = Arc::new(store());
    let stop = Arc::new(AtomicBool::new(false));
    let incrs = Arc::new(AtomicU64::new(0));
    let keys: Vec<Vec<u8>> = (0..8).map(|i| format!("k{i}").into_bytes()).collect();
    let mut workers = Vec::new();
    for t in 0..4u64 {
        let (s, stop, incrs, keys) = (s.clone(), stop.clone(), incrs.clone(), keys.clone());
        workers.push(std::thread::spawn(move || {
            let mut x = t + 1;
            while !stop.load(Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let k = &keys[(x % 8) as usize];
                match (x >> 8) % 10 {
                    0 => s.set(k, format!("{t}-{x}").as_bytes()),
                    1 => {
                        s.del(k);
                    }
                    2 => {
                        s.expire_at(k, FAR + x % 3);
                    }
                    3 => {
                        s.persist(k);
                    }
                    4 => {
                        let _ = s.copy(k, &keys[((x >> 20) % 8) as usize], true);
                    }
                    5 => {
                        if s.incr(b"ctr").is_ok() {
                            incrs.fetch_add(1, Relaxed);
                        }
                    }
                    _ => {
                        if let Some(val) = s.get(k).unwrap() {
                            assert!(val.contains(&b'-'), "{val:?}");
                        }
                    }
                }
            }
        }));
    }
    let demoter = {
        let (s, stop, keys) = (s.clone(), stop.clone(), keys.clone());
        std::thread::spawn(move || {
            let mut i = 0;
            while !stop.load(Relaxed) {
                s.demote(&keys[i % 8]);
                s.demote(b"ctr");
                if i % 3 == 0 {
                    let _ = s.promote(&keys[(i + 1) % 8], i % 2 == 0, 1);
                }
                i += 1;
            }
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(1500));
    stop.store(true, Relaxed);
    for w in workers {
        w.join().unwrap();
    }
    demoter.join().unwrap();
    assert_eq!(
        s.get(b"ctr").unwrap(),
        Some(incrs.load(Relaxed).to_string().into_bytes())
    );
    s.assert_no_leaks();
    eprintln!(
        "incrs {} captures {} applied from fetch {}",
        incrs.load(Relaxed),
        s.stats.captures.load(Relaxed),
        s.stats.applied_from_fetch.load(Relaxed)
    );
}
