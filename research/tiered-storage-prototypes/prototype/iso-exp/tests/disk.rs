//! Disk tier: record format, publication, faults, races with a read or a
//! write in flight, cancellation and resource bounds. Delays come from
//! `FaultyFile`, so the windows are wide but the schedule is still the OS's.
#![cfg(not(loom))]

mod common;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use common::{assert_clean, open_with, Backend, Fixture};
use tierpoc::file::Faults;
use tierpoc::io::IoConfig;
use tierpoc::record::HEADER;
use tierpoc::*;

fn b(s: &str) -> Bytes {
    s.as_bytes().into()
}

fn value(i: usize, len: usize) -> Bytes {
    (0..len).map(|j| (i * 31 + j * 7) as u8).collect::<Vec<u8>>().into()
}

fn get(s: &Store, c: &Client, k: &[u8]) -> Result<Value, Error> {
    s.get(c, k).map(|r| r.value.clone())
}

/// A disk store whose segment files go through a `FaultyFile` with `seed`.
fn faulty(cfg: Config, io: IoConfig, faults: Faults) -> Fixture {
    open_with(Backend::Disk, cfg, |d| tierpoc::disk::DiskConfig {
        io,
        faults: Some((7, faults)),
        ..d
    })
}

fn io(threads: usize) -> IoConfig {
    IoConfig {
        threads,
        verify_writes: true,
        ..IoConfig::default()
    }
}

fn slow(ms: u64) -> Faults {
    Faults {
        delay: Duration::from_millis(ms),
        ..Faults::default()
    }
}

fn set_faults(s: &Store, f: Faults) {
    s.faults().unwrap().set(f);
}

#[test]
fn records_cross_blocks_and_segments() {
    let s = faulty(Config::default(), io(2), Faults::default());
    let c = Client::new(usize::MAX);
    let sizes: Vec<usize> = (0..300).map(|i| [0, 1, 100, 4073, 4096, 5000, 9000][i % 7] + i).collect();
    for (i, &n) in sizes.iter().enumerate() {
        s.set(&c, format!("key{i}").as_bytes(), value(i, n)).unwrap();
        assert_eq!(s.demote(format!("key{i}").as_bytes()), Demote::Done);
    }
    for (i, &n) in sizes.iter().enumerate() {
        assert_eq!(get(&s, &c, format!("key{i}").as_bytes()).unwrap(), Value::Bulk(value(i, n)), "key{i}");
    }
    let t = s.tier_stats();
    assert!(t.segments > 10, "{t:?}");
    assert!(t.garbage_bytes > 0, "segment tails too short for the next record are counted");
    let total: u64 = sizes.iter().enumerate().map(|(i, n)| (HEADER + format!("key{i}").len() + n + 4) as u64).sum();
    assert_eq!(t.live_bytes, total);
    assert_eq!(t.segment_bytes, t.live_bytes + t.garbage_bytes);
    assert_clean(&s);
}

#[test]
fn a_bad_record_is_an_error_never_nil_or_other_bytes() {
    // (byte offset in the record, what it hits)
    let cases = [(HEADER + 1 + 2, "value"), (8, "value length"), (HEADER, "key"), (12, "version"), (0, "magic")];
    for (at, what) in cases {
        let s = faulty(Config::default(), io(1), Faults::default());
        let c = Client::new(usize::MAX);
        s.set(&c, b"k", b("12345")).unwrap();
        s.set(&c, b"j", b("j")).unwrap();
        s.demote(b"k");
        assert!(s.corrupt_record(b"k", at, 0x10));
        assert_eq!(get(&s, &c, b"k").unwrap_err(), Error::Corrupt, "{what}");
        assert_eq!(s.mget(&c, &[b"j", b"k"]).unwrap_err(), Error::Corrupt, "{what}");
        assert_eq!(s.incr(&c, b"k", 1).unwrap_err(), Error::Corrupt, "{what}");
        assert_eq!(s.append(&c, b"k", b"x").unwrap_err(), Error::Corrupt, "{what}");
        assert!(s.is_cold(b"k"), "a failed read changes nothing");
        assert_eq!(s.stats().corrupt, 4);
        s.set(&c, b"k", b("fixed")).unwrap();
        assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(b("fixed")), "a blind SET repairs the key");
        assert_clean(&s);
    }
}

#[test]
fn del_of_a_bad_record_works() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    s.demote(b"k");
    s.corrupt_record(b"k", HEADER + 1, 0xff);
    assert_eq!(s.del(&c, b"k").unwrap().value, Value::Int(1));
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Nil);
    assert_clean(&s);
}

#[test]
fn short_transfers_and_eintr_are_retried() {
    let faults = Faults {
        short_pct: 40,
        eintr_pct: 20,
        ..Faults::default()
    };
    let s = faulty(Config::default(), io(1), faults);
    let c = Client::new(usize::MAX);
    for i in 0..200 {
        let k = format!("key{i}");
        s.set(&c, k.as_bytes(), value(i, 1 + i * 37 % 6000)).unwrap();
        assert_eq!(s.demote(k.as_bytes()), Demote::Done);
    }
    for i in 0..200 {
        assert_eq!(get(&s, &c, format!("key{i}").as_bytes()).unwrap(), Value::Bulk(value(i, 1 + i * 37 % 6000)));
    }
    let f = s.faults().unwrap().counts();
    eprintln!("[short/eintr] {f:?}");
    assert!(f.short > 100 && f.eintr > 50, "{f:?}");
    assert_eq!(s.tier_stats().io.errors, 0);
    assert_clean(&s);
}

#[test]
fn capacity_bound_rejects_demotion_and_keeps_the_value() {
    let s = open_with(Backend::Disk, Config::default(), |d| tierpoc::disk::DiskConfig {
        segment_size: 8192,
        max_disk: 16384,
        ..d
    });
    let c = Client::new(usize::MAX);
    let mut done = 0;
    for i in 0..20 {
        let k = format!("key{i}");
        s.set(&c, k.as_bytes(), value(i, 3000)).unwrap();
        match s.demote(k.as_bytes()) {
            Demote::Done => done += 1,
            Demote::Failed(e) => {
                assert_eq!(e, Error::DiskFull);
                assert!(!s.is_cold(k.as_bytes()));
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(done, 4, "two 8 KiB segments hold two 3 KiB records each");
    for i in 0..20 {
        assert_eq!(get(&s, &c, format!("key{i}").as_bytes()).unwrap(), Value::Bulk(value(i, 3000)));
    }
    let t = s.tier_stats();
    assert_eq!((t.segments, t.disk_full), (2, 16));
    assert_clean(&s);
}

#[test]
fn enospc_and_eio_on_write_keep_the_value_hot() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"a", b("aaaa")).unwrap();
    s.set(&c, b"b", b("bbbb")).unwrap();
    s.set(&c, b"z", b("zzzz")).unwrap();
    set_faults(&s, Faults { write_eio_pct: 100, ..Faults::default() });
    assert_eq!(s.demote(b"a"), Demote::Failed(Error::Io));
    set_faults(&s, Faults { write_limit: Some(0), ..Faults::default() });
    assert_eq!(s.demote(b"b"), Demote::Failed(Error::DiskFull));
    // Verification reads the record back; a flipped bit there fails the write.
    set_faults(&s, Faults { flip_pct: 100, ..Faults::default() });
    assert_eq!(s.demote(b"z"), Demote::Failed(Error::Corrupt));
    set_faults(&s, Faults::default());
    for (k, v) in [("a", "aaaa"), ("b", "bbbb"), ("z", "zzzz")] {
        assert!(!s.is_cold(k.as_bytes()));
        assert_eq!(get(&s, &c, k.as_bytes()).unwrap(), Value::Bulk(b(v)));
    }
    let t = s.tier_stats();
    assert_eq!((t.write_errors, t.live_extents), (3, 0));
    assert!(t.garbage_bytes >= 3 * (HEADER as u64 + 5 + 4), "failed writes are garbage: {t:?}");
    assert_eq!(s.demote(b"a"), Demote::Done, "the next demotion works");
    assert_eq!(get(&s, &c, b"a").unwrap(), Value::Bulk(b("aaaa")));
    assert_clean(&s);
}

#[test]
fn eio_on_read_fails_the_command_and_changes_nothing() {
    let s = faulty(Config { promote: Promote::Always, ..Config::default() }, io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"n", b("41")).unwrap();
    s.set(&c, b"s", b("ab")).unwrap();
    s.set(&c, b"h", b("hot")).unwrap();
    s.demote(b"n");
    s.demote(b"s");
    set_faults(&s, Faults { read_eio_pct: 100, ..Faults::default() });
    assert_eq!(get(&s, &c, b"n").unwrap_err(), Error::Io);
    assert_eq!(s.incr(&c, b"n", 1).unwrap_err(), Error::Io);
    assert_eq!(s.append(&c, b"s", b"c").unwrap_err(), Error::Io);
    assert_eq!(s.mget(&c, &[b"h", b"s"]).unwrap_err(), Error::Io);
    assert_eq!(get(&s, &c, b"h").unwrap(), Value::Bulk(b("hot")), "hot keys are unaffected");
    s.set(&c, b"x", b("blind")).unwrap();
    assert_eq!(c.reply_bytes(), 0);
    assert_eq!(s.reply_budget().used(), 0);
    set_faults(&s, Faults::default());
    assert_eq!(s.incr(&c, b"n", 1).unwrap().value, Value::Int(42), "nothing was applied before");
    assert_eq!(s.append(&c, b"s", b"c").unwrap().value, Value::Int(3));
    assert_eq!(s.stats().io_errors, 4);
    assert_clean(&s);
}

#[test]
fn bit_flip_on_read_is_caught() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", value(1, 3000)).unwrap();
    s.demote(b"k");
    set_faults(&s, Faults { flip_pct: 100, ..Faults::default() });
    for _ in 0..50 {
        assert_eq!(get(&s, &c, b"k").unwrap_err(), Error::Corrupt);
    }
    set_faults(&s, Faults::default());
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(1, 3000)));
    assert_clean(&s);
}

#[test]
fn publication_waits_for_the_whole_write() {
    let s = faulty(Config::default(), io(2), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", value(3, 5000)).unwrap();
    set_faults(&s, slow(100));
    let mut reads = 0;
    loop {
        // Readers pin the key, so a demotion may give up as Pinned; retry.
        let outcome = std::thread::scope(|t| {
            let d = t.spawn(|| s.demote(b"k"));
            while !d.is_finished() {
                assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(3, 5000)), "read during the write");
                reads += 1;
                std::thread::sleep(Duration::from_millis(2));
            }
            d.join().unwrap()
        });
        match outcome {
            Demote::Done => break,
            Demote::Pinned => continue,
            other => panic!("{other:?}"),
        }
    }
    assert!(s.is_cold(b"k"));
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(3, 5000)), "read right after publication");
    set_faults(&s, Faults::default());
    assert!(reads > 10);
    assert_clean(&s);
}

#[test]
fn set_during_demotion_discards_the_record() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", value(1, 2000)).unwrap();
    set_faults(&s, slow(100));
    let outcome = std::thread::scope(|t| {
        let d = t.spawn(|| s.demote(b"k"));
        std::thread::sleep(Duration::from_millis(30));
        s.set(&c, b"k", b("new")).unwrap();
        d.join().unwrap()
    });
    set_faults(&s, Faults::default());
    assert_eq!(outcome, Demote::Changed);
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(b("new")));
    let t = s.tier_stats();
    assert_eq!(t.live_extents, 0);
    assert!(t.garbage_bytes >= 2000, "the orphaned record is garbage: {t:?}");
    assert_clean(&s);
}

#[test]
fn del_and_recreate_while_a_read_is_pending() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("old")).unwrap();
    s.demote(b"k");
    set_faults(&s, slow(150));
    let got = std::thread::scope(|t| {
        let r = t.spawn(|| get(&s, &Client::new(usize::MAX), b"k"));
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(s.del(&c, b"k").unwrap().value, Value::Int(1));
        s.set(&c, b"k", b("new")).unwrap();
        let t = s.tier_stats();
        assert_eq!((t.live_extents, t.io.live_ops), (1, 1), "the read still owns the old extent");
        assert!(t.files.iter().all(|f| f.exists()));
        r.join().unwrap()
    });
    set_faults(&s, Faults::default());
    let got = got.unwrap();
    assert!(got == Value::Bulk(b("old")) || got == Value::Bulk(b("new")), "{got:?}");
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(b("new")));
    assert_clean(&s);
    assert_eq!(s.tier_stats().live_extents, 0, "the old extent is freed once the read completes");
}

#[test]
fn promotion_racing_set_never_overwrites_the_set() {
    let s = faulty(Config { promote: Promote::Always, ..Config::default() }, io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("old")).unwrap();
    s.demote(b"k");
    set_faults(&s, slow(100));
    let got = std::thread::scope(|t| {
        let r = t.spawn(|| get(&s, &Client::new(usize::MAX), b"k"));
        std::thread::sleep(Duration::from_millis(30));
        s.set(&c, b"k", b("new")).unwrap();
        r.join().unwrap().unwrap()
    });
    set_faults(&s, Faults::default());
    assert!(got == Value::Bulk(b("old")) || got == Value::Bulk(b("new")), "{got:?}");
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(b("new")));
    let st = s.stats();
    assert_eq!((st.installs, st.install_aborted), (0, 1));
    assert_clean(&s);
}

#[test]
fn clean_copy_is_reused_without_a_write() {
    let s = faulty(Config { promote: Promote::Always, ..Config::default() }, io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", value(5, 3000)).unwrap();
    s.demote(b"k");
    let before = s.tier_stats();
    for _ in 0..5 {
        assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(5, 3000)));
        assert!(!s.is_cold(b"k"));
        assert_eq!(s.demote(b"k"), Demote::Done);
    }
    let after = s.tier_stats();
    assert_eq!((after.writes, after.segment_bytes), (before.writes, before.segment_bytes));
    assert_eq!(s.stats().demoted_clean, 5);
    s.set(&c, b"k", b("changed")).unwrap();
    assert_eq!(s.tier_stats().live_extents, 0, "a write drops the clean copy");
    assert_clean(&s);
}

#[test]
fn cancel_before_completion_leaves_the_operation_its_resources() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", value(1, 4000)).unwrap();
    s.demote(b"k");
    set_faults(&s, slow(200));
    let gone = AtomicBool::new(false);
    let started = Instant::now();
    let res = std::thread::scope(|t| {
        t.spawn(|| {
            std::thread::sleep(Duration::from_millis(20));
            gone.store(true, SeqCst);
        });
        s.run_cancellable(&c, Cmd::Get(b"k"), Some(&gone)).map(|r| r.value.clone())
    });
    assert_eq!(res.unwrap_err(), Error::Cancelled);
    assert!(started.elapsed() < Duration::from_millis(150), "the wait stopped early");
    assert_eq!(c.reply_bytes(), 0);
    assert_eq!(s.reply_budget().used(), 4000, "the read owns the global charge for the value it will build");
    let t = s.tier_stats();
    assert_eq!((t.io.live_ops, t.io.live_bufs, t.live_extents), (1, 1, 1), "the read still owns its buffer and ref");
    assert_eq!(s.leaks(), vec!["1 tier operations still running".to_string()], "pins are already gone");
    set_faults(&s, Faults::default());
    assert_clean(&s);
    assert_eq!(s.reply_budget().used(), 0);
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(1, 4000)));
}

#[test]
fn cancel_racing_completion_leaks_nothing() {
    let s = faulty(Config::default(), io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    s.demote(b"k");
    // The flag races the read, so either cancellation point may see it.
    let gone = AtomicBool::new(false);
    let mut cancelled = 0;
    for _ in 0..20 {
        let r = std::thread::scope(|t| {
            t.spawn(|| gone.store(true, SeqCst));
            s.run_cancellable(&c, Cmd::Get(b"k"), Some(&gone)).map(|r| r.value.clone())
        });
        match r {
            Err(Error::Cancelled) => cancelled += 1,
            Ok(v) => assert_eq!(v, Value::Bulk(b("v"))),
            Err(e) => panic!("{e:?}"),
        }
        gone.store(false, SeqCst);
        assert_eq!(c.reply_bytes(), 0);
    }
    eprintln!("[cancel racing completion] {cancelled}/20 cancelled");
    assert_clean(&s);
}

#[test]
fn read_timeout_bounds_how_long_the_fallback_holds_pins() {
    let cfg = Config {
        read_timeout: Some(Duration::from_millis(30)),
        ..Config::default()
    };
    let s = faulty(cfg, io(1), Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", b("v")).unwrap();
    s.demote(b"k");
    set_faults(&s, slow(300));
    assert_eq!(s.run_fallback(&c, Cmd::Get(b"k")).unwrap_err(), Error::Timeout);
    let held = Duration::from_nanos(s.stats().fallback_pin_ns_max);
    eprintln!("[fallback pin] held {held:?} with a 30 ms read timeout and a 300 ms read");
    assert!(held >= Duration::from_millis(30) && held < Duration::from_millis(200), "{held:?}");
    assert_eq!(s.leaks(), vec!["1 tier operations still running".to_string()]);
    set_faults(&s, Faults::default());
    assert_clean(&s);
    assert_eq!(s.run_fallback(&c, Cmd::Get(b"k")).unwrap().value, Value::Bulk(b("v")));
}

#[test]
fn permits_are_released_only_on_completion() {
    let limits = IoConfig {
        threads: 2,
        max_ops: 1,
        ..io(2)
    };
    let s = faulty(Config::default(), limits, Faults::default());
    let c = Client::new(usize::MAX);
    for k in ["a", "b", "c"] {
        s.set(&c, k.as_bytes(), b(k)).unwrap();
    }
    s.demote(b"a");
    s.demote(b"b");
    set_faults(&s, slow(150));
    std::thread::scope(|t| {
        let r = t.spawn(|| get(&s, &Client::new(usize::MAX), b"a"));
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(get(&s, &c, b"b").unwrap_err(), Error::Busy, "the only op slot is taken");
        assert_eq!(s.demote(b"c"), Demote::Failed(Error::Busy));
        assert_eq!(r.join().unwrap().unwrap(), Value::Bulk(b("a")));
    });
    set_faults(&s, Faults::default());
    assert!(!s.is_cold(b"c"));
    assert_eq!(get(&s, &c, b"b").unwrap(), Value::Bulk(b("b")));
    let io = s.tier_stats().io;
    assert!(io.max_live_ops <= 1, "{io:?}");
    assert_eq!(s.stats().busy, 1);
    assert_clean(&s);
}

#[test]
fn cancelled_read_keeps_its_buffer_until_completion() {
    let limits = IoConfig {
        max_buffers: 1,
        ..io(2)
    };
    let s = faulty(Config::default(), limits, Faults::default());
    let c = Client::new(usize::MAX);
    s.set(&c, b"a", b("a")).unwrap();
    s.set(&c, b"b", b("b")).unwrap();
    s.demote(b"a");
    s.demote(b"b");
    set_faults(&s, slow(200));
    let gone = AtomicBool::new(true);
    assert_eq!(s.run_cancellable(&c, Cmd::Get(b"a"), Some(&gone)).unwrap_err(), Error::Cancelled);
    assert_eq!(get(&s, &c, b"b").unwrap_err(), Error::Busy, "the cancelled read still owns the buffer");
    set_faults(&s, Faults::default());
    assert_clean(&s);
    assert_eq!(get(&s, &c, b"b").unwrap(), Value::Bulk(b("b")));
    let io = s.tier_stats().io;
    assert!(io.max_live_bufs <= 1, "{io:?}");
    assert_clean(&s);
}

/// Op slots, buffers, in-flight bytes and the reply budget all exhausted at
/// once: every command returns promptly with an error or a value.
#[test]
fn exhausted_resources_give_errors_not_deadlock() {
    let limits = IoConfig {
        threads: 1,
        max_ops: 3,
        max_buffers: 2,
        max_bytes: 8 << 10,
        verify_writes: true,
    };
    let cfg = Config {
        reply_bytes_global: 6000,
        ..Config::default()
    };
    let s = faulty(cfg, limits, Faults::default());
    let c = Client::new(usize::MAX);
    for i in 0..8 {
        let k = format!("key{i}");
        s.set(&c, k.as_bytes(), value(i, 3000)).unwrap();
        if i < 6 {
            s.demote(k.as_bytes());
        }
    }
    set_faults(&s, slow(30));
    let (tx, rx) = mpsc::channel();
    let mut outcomes = std::collections::BTreeMap::new();
    std::thread::scope(|t| {
        for w in 0..8 {
            let (s, tx) = (&s, tx.clone());
            t.spawn(move || {
                let c = Client::new(usize::MAX);
                for i in 0..40 {
                    let k = format!("key{}", (w + i) % 8);
                    let r = match i % 4 {
                        0 => s.incr(&c, k.as_bytes(), 1).map(|_| ()),
                        1 => match s.demote(k.as_bytes()) {
                            Demote::Failed(e) => Err(e),
                            _ => Ok(()),
                        },
                        _ => s.get(&c, k.as_bytes()).map(|_| ()),
                    };
                    tx.send(r.map_err(|e| format!("{e:?}"))).unwrap();
                }
            });
        }
        drop(tx);
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(r) => *outcomes.entry(r.err().unwrap_or_else(|| "ok".into())).or_insert(0) += 1,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => panic!("no progress for 60 s: deadlock"),
            }
        }
    });
    set_faults(&s, Faults::default());
    eprintln!("[exhaustion] outcomes {outcomes:?}");
    let io = s.tier_stats().io;
    eprintln!("[exhaustion] {io:?}, reply max {}", s.reply_budget().max_seen());
    assert!(io.max_live_ops <= 3 && io.max_live_bufs <= 2 && io.max_live_bytes <= 8 << 10, "{io:?}");
    assert!(s.reply_budget().max_seen() <= 6000);
    assert!(outcomes.keys().all(|k| ["ok", "Busy", "ReplyLimit", "NotInteger"].contains(&k.as_str())), "{outcomes:?}");
    assert_clean(&s);
}

#[test]
fn slow_client_holding_replies_hits_the_global_cap() {
    let cfg = Config {
        reply_bytes_global: 16 << 10,
        ..Config::default()
    };
    let s = faulty(cfg, io(2), Faults::default());
    let c = Client::new(usize::MAX);
    for i in 0..40 {
        s.set(&c, format!("key{i}").as_bytes(), value(i, 1024)).unwrap();
        s.demote(format!("key{i}").as_bytes());
    }
    s.set(&c, b"hot", value(99, 1024)).unwrap();
    let slow = Client::new(usize::MAX);
    let mut held = Vec::new();
    for i in 0..40 {
        match s.get(&slow, format!("key{i}").as_bytes()) {
            Ok(r) => held.push(r),
            Err(e) => assert_eq!(e, Error::ReplyLimit),
        }
    }
    assert_eq!(held.len(), 16, "16 KiB of cold replies, then the cap");
    let other = Client::new(usize::MAX);
    assert_eq!(s.get(&other, b"key0").unwrap_err(), Error::ReplyLimit);
    assert_eq!(get(&s, &other, b"hot").unwrap(), Value::Bulk(value(99, 1024)), "hot replies are not globally capped");
    assert_eq!(s.reply_budget().used(), 16 << 10);
    let mut out = Vec::new();
    for r in held.drain(..8) {
        r.write_to(&mut out);
    }
    assert_eq!(get(&s, &other, b"key0").unwrap(), Value::Bulk(value(0, 1024)));
    drop(held);
    assert_eq!((slow.reply_bytes(), s.reply_budget().used()), (0, 0));
    assert!(s.reply_budget().max_seen() <= 16 << 10);
    assert_clean(&s);
}
