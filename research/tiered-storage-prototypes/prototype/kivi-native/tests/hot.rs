//! Hot-only behaviour, run in both configurations (with and without `tier`).
#![cfg(not(loom))]

use kivi_native::{Config, Error, Store};

#[test]
fn hot_commands_in_either_configuration() {
    let s = Store::new(Config {
        shards: 4,
        ..Config::default()
    });
    s.set(b"a", b"1");
    assert_eq!(s.incr(b"a").unwrap(), 2);
    assert_eq!(s.get(b"a").unwrap().unwrap(), b"2");
    s.set_ex(b"a", b"3", 4_000_000_000_000);
    assert!(s.persist(b"a"));
    s.rename(b"a", b"b").unwrap();
    assert!(s.copy(b"b", b"c", false).unwrap());
    assert_eq!(s.get(b"c").unwrap().unwrap(), b"3");
    assert!(s.del(b"b"));
    assert_eq!(s.rename(b"b", b"d"), Err(Error::NoSuchKey));
    assert_eq!(s.len(), 1);
    assert_eq!(s.index_refs(), 0);
    s.flushdb();
    assert!(s.is_empty());
}
