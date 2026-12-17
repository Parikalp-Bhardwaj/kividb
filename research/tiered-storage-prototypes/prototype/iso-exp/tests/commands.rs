//! Command tests, each run on the in-memory tier and on the disk tier.
#![cfg(not(loom))]

mod common;

use common::{assert_clean, open, Backend, Fixture};
use tierpoc::*;

macro_rules! on_both_tiers {
    ($($name:ident),* $(,)?) => {$(
        mod $name {
            #[test]
            fn mem() {
                super::$name(super::Backend::Mem)
            }
            #[test]
            fn disk() {
                super::$name(super::Backend::Disk)
            }
        }
    )*};
}

on_both_tiers!(
    string_commands_in_every_mode,
    reply_bytes_are_charged_until_written_or_dropped,
    reply_outlives_the_value_it_returned,
    direct_read_leaves_the_key_cold,
    always_promote_keeps_a_clean_copy,
    promotion_without_clean_copy_frees_the_extent,
    second_miss_promotes,
    rmw_and_writes_on_cold_keys,
    mget_mixes_hot_and_cold_and_mset_overwrites_cold,
    versions_grow_across_del_and_recreate,
    rounds_exhausted_falls_back_without_error,
    set_demote_get_and_del,
    global_reply_budget_is_shared_by_clients,
    reply_limit_never_hides_an_incr_or_append,
);

fn store(b: Backend, mode: Mode, promote: Promote) -> Fixture {
    open(
        b,
        Config {
            mode,
            promote,
            ..Config::default()
        },
    )
}

fn b(s: &str) -> Bytes {
    s.as_bytes().into()
}

fn bulk(s: &str) -> Value {
    Value::Bulk(b(s))
}

fn get(s: &Store, c: &Client, k: &str) -> Value {
    s.get(c, k.as_bytes()).unwrap().value.clone()
}

const MODES: [Mode; 3] = [Mode::RamNoPin, Mode::Ram, Mode::Tiered];

fn string_commands_in_every_mode(bk: Backend) {
    for mode in MODES {
        let s = store(bk, mode, Promote::Never);
        let c = Client::new(usize::MAX);
        assert_eq!(get(&s, &c, "k"), Value::Nil);
        assert_eq!(s.set(&c, b"k", b("v1")).unwrap().value, Value::Ok);
        assert_eq!(get(&s, &c, "k"), bulk("v1"));
        assert_eq!(s.append(&c, b"k", b"23").unwrap().value, Value::Int(4));
        assert_eq!(get(&s, &c, "k"), bulk("v123"));
        assert_eq!(s.incr(&c, b"k", 1).unwrap_err(), Error::NotInteger);
        assert_eq!(s.incr(&c, b"n", 5).unwrap().value, Value::Int(5));
        assert_eq!(s.incr(&c, b"n", -7).unwrap().value, Value::Int(-2));
        s.set(&c, b"big", b(&i64::MAX.to_string())).unwrap();
        assert_eq!(s.incr(&c, b"big", 1).unwrap_err(), Error::Overflow);
        assert_eq!(s.del(&c, b"k").unwrap().value, Value::Int(1));
        assert_eq!(s.del(&c, b"k").unwrap().value, Value::Int(0));
        assert_eq!(s.append(&c, b"k", b"x").unwrap().value, Value::Int(1));

        let pairs = [(&b"a"[..], b("1")), (&b"b"[..], b("2")), (&b"a"[..], b("3"))];
        s.mset(&c, &pairs).unwrap();
        let keys: [&[u8]; 3] = [b"a", b"b", b"zz"];
        assert_eq!(
            s.mget(&c, &keys).unwrap().value,
            Value::Multi(vec![Some(b("3")), Some(b("2")), None]),
            "MSET with a repeated key: the last value wins"
        );
        assert_eq!(s.demote(b"a"), if mode == Mode::Tiered { Demote::Done } else { Demote::Disabled });
        assert_clean(&s);
    }
}

fn reply_bytes_are_charged_until_written_or_dropped(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::Never);
    let c = Client::new(10);
    s.set(&c, b"k", b("12345678")).unwrap();
    s.set(&c, b"j", b("abc")).unwrap();
    s.demote(b"k");

    let r1 = s.get(&c, b"k").unwrap();
    assert_eq!(c.reply_bytes(), 8, "a cold read's reply stays charged after the command");
    assert_eq!(s.reply_budget().used(), 8, "and so does its global charge");
    assert_eq!(s.get(&c, b"j").unwrap_err(), Error::ReplyLimit);
    assert_eq!(c.reply_bytes(), 8, "a refused reply leaves nothing charged");
    let mut out = Vec::new();
    r1.write_to(&mut out);
    assert_eq!(out, b"12345678");
    assert_eq!(c.reply_bytes(), 0);
    assert_eq!(s.reply_budget().used(), 0);

    let keys: [&[u8]; 2] = [b"j", b"k"];
    assert_eq!(s.mget(&c, &keys).unwrap_err(), Error::ReplyLimit);
    let r2 = s.get(&c, b"j").unwrap();
    assert_eq!(c.reply_bytes(), 3);
    drop(r2);
    assert_eq!(c.reply_bytes(), 0, "a reply dropped unwritten (client gone) is released");
}

fn reply_outlives_the_value_it_returned(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::Never);
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("old")).unwrap();
    let r = s.get(&c, b"k").unwrap();
    s.set(&c, b"k", b("new")).unwrap();
    s.del(&c, b"k").unwrap();
    assert_eq!(r.value, bulk("old"));
    assert_eq!(c.reply_bytes(), 3, "the old value is still held by the reply");
}

fn direct_read_leaves_the_key_cold(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::Never);
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert!(s.is_cold(b"k"));
    assert_eq!(get(&s, &c, "k"), bulk("v"));
    assert!(s.is_cold(b"k"));
    let st = s.stats();
    assert_eq!((st.fetches, st.direct_replies, st.installs), (1, 1, 0));
    assert_clean(&s);
}

fn always_promote_keeps_a_clean_copy(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::Always);
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    s.demote(b"k");
    assert_eq!(get(&s, &c, "k"), bulk("v"));
    assert!(!s.is_cold(b"k"));
    assert_clean(&s);
    let (writes, _) = s.io_counts();
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert_eq!(s.io_counts().0, writes, "a clean copy is demoted without a write");
    assert_eq!(s.stats().demoted_clean, 1);

    s.demote(b"k");
    get(&s, &c, "k");
    s.set(&c, b"k", b("w")).unwrap();
    assert_clean(&s);
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert_eq!(s.io_counts().0, writes + 1, "a modified value is written again");
    assert_eq!(get(&s, &c, "k"), bulk("w"));
    assert_clean(&s);
}

fn promotion_without_clean_copy_frees_the_extent(bk: Backend) {
    let s = open(
        bk,
        Config {
            promote: Promote::Always,
            keep_clean_copy: false,
            ..Config::default()
        },
    );
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    s.demote(b"k");
    get(&s, &c, "k");
    assert!(!s.is_cold(b"k"));
    assert_clean(&s);
    let (writes, _) = s.io_counts();
    s.demote(b"k");
    assert_eq!(s.io_counts().0, writes + 1);
}

fn second_miss_promotes(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::OnSecondMiss);
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    s.demote(b"k");
    assert_eq!(get(&s, &c, "k"), bulk("v"));
    assert!(s.is_cold(b"k"), "first miss reads direct");
    assert_eq!(get(&s, &c, "k"), bulk("v"));
    assert!(!s.is_cold(b"k"), "second miss promotes");
    s.demote(b"k");
    get(&s, &c, "k");
    assert!(s.is_cold(b"k"), "the ghost bit is reset by demotion");
    assert_clean(&s);
}

fn rmw_and_writes_on_cold_keys(bk: Backend) {
    for promote in [Promote::Never, Promote::Always, Promote::OnSecondMiss] {
        let s = store(bk, Mode::Tiered, promote);
        let c = Client::new(usize::MAX);
        s.set(&c, b"n", b("40")).unwrap();
        s.set(&c, b"s", b("ab")).unwrap();
        s.set(&c, b"x", b("1")).unwrap();
        s.set(&c, b"y", b("1")).unwrap();
        for k in ["n", "s", "x", "y"] {
            assert_eq!(s.demote(k.as_bytes()), Demote::Done);
        }
        assert_eq!(s.incr(&c, b"n", 2).unwrap().value, Value::Int(42));
        assert_eq!(s.append(&c, b"s", b"c").unwrap().value, Value::Int(3));
        assert_eq!(get(&s, &c, "s"), bulk("abc"));
        s.set(&c, b"x", b("2")).unwrap();
        assert_eq!(s.del(&c, b"y").unwrap().value, Value::Int(1), "a cold key exists");
        assert_eq!(get(&s, &c, "x"), bulk("2"));
        assert_eq!(s.stats().fallbacks, 0);
        assert_clean(&s);
        assert!(s.io_counts().1 >= 2);
    }
}

fn mget_mixes_hot_and_cold_and_mset_overwrites_cold(bk: Backend) {
    for promote in [Promote::Never, Promote::Always, Promote::OnSecondMiss] {
        let s = store(bk, Mode::Tiered, promote);
        let c = Client::new(usize::MAX);
        let keys: Vec<Vec<u8>> = (0..16).map(|i| format!("key{i}").into_bytes()).collect();
        for (i, k) in keys.iter().enumerate() {
            s.set(&c, k, b(&i.to_string())).unwrap();
            if i % 2 == 0 {
                s.demote(k);
            }
        }
        let refs: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
        let want: Vec<Option<Bytes>> = (0..16).map(|i| Some(b(&i.to_string()))).collect();
        assert_eq!(s.mget(&c, &refs).unwrap().value, Value::Multi(want));
        let pairs: Vec<(&[u8], Bytes)> = refs.iter().map(|k| (*k, b("z"))).collect();
        s.mset(&c, &pairs).unwrap();
        assert_eq!(s.mget(&c, &refs).unwrap().value, Value::Multi(vec![Some(b("z")); 16]));
        assert_clean(&s);
    }
}

fn versions_grow_across_del_and_recreate(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::Always);
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("1")).unwrap();
    let v1 = s.version(b"k").unwrap();
    s.demote(b"k");
    assert_eq!(s.version(b"k"), Some(v1), "demotion keeps the logical version");
    get(&s, &c, "k");
    assert_eq!(s.version(b"k"), Some(v1), "promotion keeps the logical version");
    s.del(&c, b"k").unwrap();
    assert_eq!(s.version(b"k"), None);
    s.set(&c, b"k", b("1")).unwrap();
    let v2 = s.version(b"k").unwrap();
    assert!(v2 > v1, "re-created key got version {v2}, old one had {v1}");
    s.incr(&c, b"k", 1).unwrap();
    assert!(s.version(b"k").unwrap() > v2);
}

fn rounds_exhausted_falls_back_without_error(bk: Backend) {
    let s = open(
        bk,
        Config {
            max_rounds: 1,
            ..Config::default()
        },
    );
    let c = Client::new(usize::MAX);
    s.set(&c, b"n", b("1")).unwrap();
    s.demote(b"n");
    assert_eq!(s.incr(&c, b"n", 1).unwrap().value, Value::Int(2));
    // A: INCR installs, then has no round left. C: its first capture is
    // pinned. B never pins.
    let want = if s.config().arch == Arch::B { 0 } else { 1 };
    assert_eq!(s.stats().fallbacks, want);
    s.demote(b"n");
    assert_eq!(get(&s, &c, "n"), bulk("2"));
    assert_eq!(s.stats().fallbacks, want, "a direct read needs one round");
    assert_clean(&s);
}

fn set_demote_get_and_del(bk: Backend) {
    let s = store(bk, Mode::Tiered, Promote::Never);
    let c = Client::new(usize::MAX);
    let big: Bytes = (0..10_000u32).map(|i| (i % 251) as u8).collect::<Vec<u8>>().into();
    s.set(&c, b"big", big.clone()).unwrap();
    s.set(&c, b"k", b("v")).unwrap();
    assert_eq!(s.demote(b"big"), Demote::Done);
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert_eq!(s.get(&c, b"big").unwrap().value, Value::Bulk(big));
    assert_eq!(s.del(&c, b"big").unwrap().value, Value::Int(1));
    assert_eq!(get(&s, &c, "big"), Value::Nil);
    assert_eq!(get(&s, &c, "k"), bulk("v"));
    assert_eq!(s.del(&c, b"k").unwrap().value, Value::Int(1));
    assert_eq!(s.del(&c, b"k").unwrap().value, Value::Int(0));
    assert_clean(&s);
    let t = s.tier_stats();
    assert_eq!((t.live_extents, t.live_bytes), (0, 0), "DEL released both extents");
    if bk == Backend::Disk {
        assert!(t.garbage_bytes >= 10_000, "dead records are garbage: {t:?}");
        assert!(t.files.iter().all(|f| f.exists()), "segment files are never deleted while the store lives");
    }
}

fn global_reply_budget_is_shared_by_clients(bk: Backend) {
    let s = open(
        bk,
        Config {
            reply_bytes_global: 10,
            ..Config::default()
        },
    );
    let (a, z) = (Client::new(usize::MAX), Client::new(usize::MAX));
    s.set(&a, b"x", b("12345678")).unwrap();
    s.set(&a, b"y", b("abcd")).unwrap();
    s.demote(b"x");
    s.demote(b"y");
    let held = s.get(&a, b"x").unwrap();
    assert_eq!(s.reply_budget().used(), 8);
    assert_eq!(s.get(&z, b"y").unwrap_err(), Error::ReplyLimit, "another client hits the global cap");
    assert_eq!(z.reply_bytes(), 0, "a refused reservation leaves the client uncharged");
    assert_eq!(s.stats().fetches, 1, "the refused GET read nothing");
    drop(held);
    assert_eq!(s.get(&z, b"y").unwrap().value, bulk("abcd"));
    assert_eq!(s.reply_budget().used(), 0);
    assert!(s.reply_budget().max_seen() <= 10);
    assert_clean(&s);
}

/// A reply-budget error must mean "not executed": INCR and APPEND reserve
/// before they read and before they write, and their replies are integers.
fn reply_limit_never_hides_an_incr_or_append(bk: Backend) {
    let s = open(
        bk,
        Config {
            reply_bytes_global: 4,
            ..Config::default()
        },
    );
    let c = Client::new(usize::MAX);
    s.set(&c, b"n", b("41")).unwrap();
    s.set(&c, b"s", b("ab")).unwrap();
    s.set(&c, b"hog", b("1234")).unwrap();
    for k in ["n", "s", "hog"] {
        s.demote(k.as_bytes());
    }
    let hog = s.get(&c, b"hog").unwrap();
    assert_eq!(s.incr(&c, b"n", 1).unwrap_err(), Error::ReplyLimit);
    assert_eq!(s.append(&c, b"s", b"c").unwrap_err(), Error::ReplyLimit);
    assert_eq!(s.peek(b"n").as_deref(), Some(&b"41"[..]), "a refused INCR changed nothing");
    assert_eq!(s.peek(b"s").as_deref(), Some(&b"ab"[..]), "a refused APPEND changed nothing");
    assert!(s.is_cold(b"n") && s.is_cold(b"s"));
    drop(hog);
    assert_eq!(s.incr(&c, b"n", 1).unwrap().value, Value::Int(42), "the retry runs exactly once");
    assert_eq!(s.append(&c, b"s", b"c").unwrap().value, Value::Int(3));
    assert_eq!(get(&s, &c, "n"), bulk("42"));
    assert_eq!(get(&s, &c, "s"), bulk("abc"));
    assert_eq!(c.reply_bytes(), 0);
    assert_eq!(s.reply_budget().used(), 0);
    assert_clean(&s);
}
