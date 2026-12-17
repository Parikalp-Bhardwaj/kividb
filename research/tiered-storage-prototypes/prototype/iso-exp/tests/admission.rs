//! Disk admission, abandoned writes, bounded waits and shutdown
//! (DISK-ADMISSION-AND-TIMEOUTS.md). A bounded wait is the client's; the
//! file operation under it is never cut short, so every test checks that
//! it keeps its resources until it really completes.
#![cfg(not(loom))]

mod common;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

use common::{assert_clean, open_arch, open_with, Backend, Fixture, OpenOnDrop, TempDir};
use tierpoc::disk::DiskConfig;
use tierpoc::file::{FaultPlan, Faults};
use tierpoc::io::IoConfig;
use tierpoc::record::record_len;
use tierpoc::*;

const SECS: Duration = Duration::from_secs(10);

fn b(s: &str) -> Bytes {
    s.as_bytes().into()
}

fn value(i: usize, len: usize) -> Bytes {
    (0..len).map(|j| (i * 31 + j * 7) as u8).collect::<Vec<u8>>().into()
}

fn get(s: &Store, c: &Client, k: &[u8]) -> Result<Value, Error> {
    s.get(c, k).map(|r| r.value.clone())
}

fn io(threads: usize, max_ops: usize) -> IoConfig {
    IoConfig {
        threads,
        max_ops,
        verify_writes: false,
        ..IoConfig::default()
    }
}

fn disk(cfg: Config, io: IoConfig, f: impl FnOnce(DiskConfig) -> DiskConfig) -> Fixture {
    open_with(Backend::Disk, cfg, |d| {
        f(DiskConfig {
            io,
            faults: Some((7, Faults::default())),
            ..d
        })
    })
}

fn disk_arch(arch: Arch, cfg: Config, io: IoConfig) -> Fixture {
    open_arch(Backend::Disk, Config { arch, ..cfg }, |d| DiskConfig {
        io,
        faults: Some((7, Faults::default())),
        ..d
    })
}

fn plan(s: &Store) -> &FaultPlan {
    s.faults().unwrap()
}

fn wait_until(what: &str, f: impl Fn() -> bool) {
    let end = Instant::now() + SECS;
    while !f() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn busy_admissions_do_not_consume_disk_space() {
    let s = disk(Config::default(), io(1, 1), |d| DiskConfig {
        segment_size: 8192,
        max_disk: 16384,
        ..d
    });
    let c = Client::new(usize::MAX);
    s.set(&c, b"r", b("v")).unwrap();
    assert_eq!(s.demote(b"r"), Demote::Done);
    for i in 0..20 {
        s.set(&c, format!("key{i}").as_bytes(), value(i, 3000)).unwrap();
    }
    let before = s.tier_stats();
    plan(&s).close_gate(true, false);
    let _open = OpenOnDrop(plan(&s));
    std::thread::scope(|t| {
        let _open_in_scope = OpenOnDrop(plan(&s));
        let r = t.spawn(|| get(&s, &Client::new(usize::MAX), b"r"));
        assert!(plan(&s).wait_gated(1, SECS), "the read holds the only op slot");
        for round in 0..3 {
            for i in 0..20 {
                assert_eq!(s.demote(format!("key{i}").as_bytes()), Demote::Failed(Error::Busy), "round {round}, key{i}");
            }
        }
        let t = s.tier_stats();
        assert_eq!(
            (t.segment_bytes, t.garbage_bytes, t.disk_full, t.write_errors),
            (before.segment_bytes, before.garbage_bytes, 0, 0),
            "60 refused admissions took no file space"
        );
        assert_eq!(t.io.busy, 60);
        plan(&s).open_gate();
        assert_eq!(r.join().unwrap().unwrap(), Value::Bulk(b("v")));
    });
    let mut done = 0;
    for i in 0..20 {
        match s.demote(format!("key{i}").as_bytes()) {
            Demote::Done => done += 1,
            Demote::Failed(Error::DiskFull) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(done, 4, "two 8 KiB segments still hold four 3 KiB records");
    let t = s.tier_stats();
    assert_eq!(t.segment_bytes, t.live_bytes + t.garbage_bytes);
    for i in 0..20 {
        assert_eq!(get(&s, &c, format!("key{i}").as_bytes()).unwrap(), Value::Bulk(value(i, 3000)));
    }
    assert_clean(&s);
}

#[test]
fn enospc_after_a_partial_write_leaves_garbage_and_keeps_the_value() {
    let s = disk(Config::default(), io(1, 4), |d| d);
    let c = Client::new(usize::MAX);
    s.set(&c, b"a", value(1, 1000)).unwrap();
    s.set(&c, b"b", value(2, 1000)).unwrap();
    let rec = record_len(1, 1000) as u64;
    plan(&s).set(Faults {
        write_limit: Some(rec / 2),
        ..Faults::default()
    });
    assert_eq!(s.demote(b"a"), Demote::Failed(Error::DiskFull));
    let f = plan(&s).counts();
    assert_eq!((f.short, f.enospc), (1, 1), "half the record was written, then ENOSPC");
    let t = s.tier_stats();
    assert_eq!((t.live_extents, t.write_errors, t.segment_bytes, t.garbage_bytes), (0, 1, rec, rec));
    assert!(!s.is_cold(b"a"));
    assert_eq!(get(&s, &c, b"a").unwrap(), Value::Bulk(value(1, 1000)));
    plan(&s).set(Faults::default());
    assert_eq!(s.demote(b"b"), Demote::Done);
    let t = s.tier_stats();
    assert_eq!((t.segment_bytes, t.live_bytes, t.garbage_bytes), (2 * rec, rec, rec), "the torn range is not reused");
    assert_eq!(get(&s, &c, b"b").unwrap(), Value::Bulk(value(2, 1000)));
    assert_eq!(s.demote(b"a"), Demote::Done);
    assert_eq!(get(&s, &c, b"a").unwrap(), Value::Bulk(value(1, 1000)));
    assert_clean(&s);
}

#[test]
fn abandoned_write_keeps_its_buffer_and_permit_until_it_completes() {
    let s = disk(Config::default(), io(1, 1), |d| DiskConfig {
        write_timeout: Some(Duration::from_millis(50)),
        ..d
    });
    let c = Client::new(usize::MAX);
    s.set(&c, b"a", value(1, 1000)).unwrap();
    s.set(&c, b"b", value(2, 1000)).unwrap();
    let rec = record_len(1, 1000) as u64;
    plan(&s).close_gate(false, true);
    let _open = OpenOnDrop(plan(&s));
    let started = Instant::now();
    assert_eq!(s.demote(b"a"), Demote::Failed(Error::Timeout));
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(50) && waited < Duration::from_secs(2), "{waited:?}");
    assert!(plan(&s).wait_gated(1, SECS));
    let t = s.tier_stats();
    assert_eq!(
        (t.io.live_ops, t.io.live_bufs, t.io.live_bytes, t.io.orphaned, t.io.abandoned),
        (1, 1, rec as usize, 1, 1),
        "the orphaned write still owns its slot, buffer and bytes"
    );
    assert_eq!((t.live_extents, t.segment_bytes, t.garbage_bytes), (0, rec, rec), "its range is garbage, never reused");
    assert_eq!(s.demote(b"b"), Demote::Failed(Error::Busy), "the only op slot is still taken");
    assert!(!s.is_cold(b"a"));
    assert_eq!(get(&s, &c, b"a").unwrap(), Value::Bulk(value(1, 1000)));
    plan(&s).open_gate();
    assert!(s.wait_idle(SECS));
    let t = s.tier_stats();
    assert_eq!((t.io.orphaned, t.io.live_ops, t.io.live_bufs), (0, 0, 0));
    assert_eq!(t.live_extents, 0, "a write nobody waited for is never published");
    assert!(!s.is_cold(b"a"));
    assert_eq!(s.demote(b"b"), Demote::Done);
    assert_eq!(s.demote(b"a"), Demote::Done);
    assert_eq!(get(&s, &c, b"a").unwrap(), Value::Bulk(value(1, 1000)));
    assert_eq!(get(&s, &c, b"b").unwrap(), Value::Bulk(value(2, 1000)));
    assert_clean(&s);
}

/// The orphan writes 150 ms after its demoter gave up. A record placed in
/// its range meanwhile would be overwritten.
#[test]
fn an_abandoned_range_is_never_reused() {
    let s = disk(Config::default(), io(2, 4), |d| DiskConfig {
        write_timeout: Some(Duration::from_millis(30)),
        ..d
    });
    let c = Client::new(usize::MAX);
    s.set(&c, b"a", value(1, 1000)).unwrap();
    s.set(&c, b"b", value(2, 1000)).unwrap();
    plan(&s).set(Faults {
        delay: Duration::from_millis(200),
        ..Faults::default()
    });
    assert_eq!(s.demote(b"a"), Demote::Failed(Error::Timeout));
    plan(&s).set(Faults::default());
    assert_eq!(s.demote(b"b"), Demote::Done);
    assert!(s.wait_idle(SECS));
    assert_eq!(get(&s, &c, b"b").unwrap(), Value::Bulk(value(2, 1000)), "the late write landed elsewhere");
    let t = s.tier_stats();
    assert_eq!(t.segment_bytes, t.live_bytes + t.garbage_bytes);
    assert_clean(&s);
}

#[test]
fn repeated_cancellations_and_timeouts_leak_nothing() {
    const N: usize = 30;
    let s = disk(Config::default(), io(2, 4), |d| DiskConfig {
        write_timeout: Some(Duration::from_millis(5)),
        ..d
    });
    let c = Client::new(usize::MAX);
    s.set(&c, b"k", value(1, 2000)).unwrap();
    assert_eq!(s.demote(b"k"), Demote::Done);
    let rec_w = record_len(1, 500) as u64;
    let garbage = s.tier_stats().garbage_bytes;
    plan(&s).close_gate(true, true);
    let _open = OpenOnDrop(plan(&s));
    for i in 0..N {
        let gone = AtomicBool::new(false);
        std::thread::scope(|t| {
            let _open_in_scope = OpenOnDrop(plan(&s));
            let r = t.spawn(|| s.run_cancellable(&c, Cmd::Get(b"k"), Some(&gone)).map(|r| r.value.clone()));
            assert!(plan(&s).wait_gated(1, SECS));
            gone.store(true, SeqCst);
            assert_eq!(r.join().unwrap().unwrap_err(), Error::Cancelled, "cycle {i}");
        });
        s.set(&c, b"w", value(i, 500)).unwrap();
        assert_eq!(s.demote(b"w"), Demote::Failed(Error::Timeout), "cycle {i}");
        assert!(plan(&s).wait_gated(2, SECS));
        assert_eq!(s.tier_stats().io.orphaned, 2);
        plan(&s).pass(2);
        wait_until("both orphans to complete", || s.tier_stats().io.orphaned == 0);
    }
    plan(&s).open_gate();
    assert!(s.wait_idle(SECS));
    let t = s.tier_stats();
    let io = t.io;
    assert_eq!((io.live_ops, io.live_bufs, io.live_bytes, io.orphaned), (0, 0, 0, 0));
    assert_eq!((io.abandoned, io.results, io.result_bytes), (2 * N as u64, 0, 0));
    assert!(io.max_live_ops <= 4 && io.max_live_bufs <= 4, "{io:?}");
    assert!(io.pooled_buffer_bytes <= 4 * 4096, "{io:?}");
    assert_eq!((c.reply_bytes(), s.reply_budget().used()), (0, 0));
    assert_eq!(t.garbage_bytes - garbage, N as u64 * rec_w);
    assert_eq!(t.live_extents, 1);
    assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(1, 2000)));
    assert_clean(&s);
}

#[test]
fn hanging_read_returns_an_explicit_timeout() {
    for arch in [Arch::A, Arch::B, Arch::C] {
        let cfg = Config {
            read_timeout: Some(Duration::from_millis(50)),
            ..Config::default()
        };
        let s = disk_arch(arch, cfg, io(2, 8));
        let c = Client::new(usize::MAX);
        s.set(&c, b"k", value(1, 3000)).unwrap();
        s.set(&c, b"n", b("41")).unwrap();
        s.demote(b"k");
        s.demote(b"n");
        plan(&s).close_gate(true, false);
        let _open = OpenOnDrop(plan(&s));
        let cmds: [(&str, Cmd, usize); 3] = [
            ("GET", Cmd::Get(b"k"), 3000),
            ("MGET", Cmd::MGet(&[b"k", b"n"]), 3000),
            ("INCR", Cmd::Incr(b"n", 1), 2),
        ];
        for (name, cmd, charged) in cmds {
            let started = Instant::now();
            let r = s.run(&c, cmd).map(|r| r.value.clone());
            let waited = started.elapsed();
            assert_eq!(r, Err(Error::Timeout), "{arch:?} {name}: an explicit error, never nil");
            assert!(waited >= Duration::from_millis(50) && waited < Duration::from_secs(2), "{arch:?} {name}: {waited:?}");
            let t = s.tier_stats();
            assert_eq!((t.io.orphaned, t.io.live_ops, t.io.live_bufs), (1, 1, 1), "{arch:?} {name}");
            assert_eq!(c.reply_bytes(), 0);
            assert_eq!(s.reply_budget().used(), charged, "{arch:?} {name}: the orphan keeps its charge");
            assert_eq!(s.leaks(), vec!["1 tier operations still running".to_string()]);
            plan(&s).pass(1);
            assert!(s.wait_idle(SECS));
            assert_eq!(s.reply_budget().used(), 0);
            assert_eq!(s.tier_stats().io.orphaned, 0);
        }
        plan(&s).open_gate();
        assert_eq!(s.peek(b"n"), Some(b("41")), "{arch:?}: a timed-out INCR is not applied");
        assert_eq!(get(&s, &c, b"k").unwrap(), Value::Bulk(value(1, 3000)));
        assert_clean(&s);
    }
}

#[test]
fn mget_waits_once_for_all_its_keys() {
    for arch in [Arch::A, Arch::B, Arch::C] {
        let cfg = Config {
            read_timeout: Some(Duration::from_millis(150)),
            ..Config::default()
        };
        let s = disk_arch(arch, cfg, io(1, 8));
        let c = Client::new(usize::MAX);
        for k in ["a", "b", "c"] {
            s.set(&c, k.as_bytes(), b(k)).unwrap();
            s.demote(k.as_bytes());
        }
        plan(&s).set(Faults {
            delay: Duration::from_millis(100),
            ..Faults::default()
        });
        let started = Instant::now();
        let r = s.mget(&c, &[b"a", b"b", b"c"]).map(|r| r.value.clone());
        let waited = started.elapsed();
        assert_eq!(r, Err(Error::Timeout), "{arch:?}: three 100 ms reads in one 150 ms budget");
        assert!(waited < Duration::from_millis(280), "{arch:?}: waited {waited:?}");
        plan(&s).set(Faults::default());
        assert_clean(&s);
    }
}

/// An RMW whose key is rewritten and demoted during its read retries with a
/// second read. Each read is held for 60% of `read_timeout`: one deadline
/// per round would let it succeed; one per command must not.
#[test]
fn rmw_retries_share_one_deadline() {
    let hold = Duration::from_millis(180);
    for arch in [Arch::A, Arch::B, Arch::C] {
        let cfg = Config {
            read_timeout: Some(Duration::from_millis(300)),
            ..Config::default()
        };
        let s = disk_arch(arch, cfg, io(2, 8));
        let c = Client::new(usize::MAX);
        s.set(&c, b"n", b("1")).unwrap();
        s.demote(b"n");
        let p = plan(&s);
        p.close_gate(true, false);
        let _open = OpenOnDrop(p);
        std::thread::scope(|t| {
            let _open_in_scope = OpenOnDrop(p);
            let r = t.spawn(|| {
                let started = Instant::now();
                (s.incr(&Client::new(usize::MAX), b"n", 1).map(|r| r.value.clone()), started.elapsed())
            });
            assert!(p.wait_gated(1, SECS));
            std::thread::sleep(hold);
            s.set(&c, b"n", b("5")).unwrap();
            assert_eq!(s.demote(b"n"), Demote::Done);
            let calls = p.counts().calls;
            p.pass(1);
            wait_until("the first read to finish", || p.counts().calls > calls);
            assert!(p.wait_gated(1, SECS), "{arch:?}: the RMW reads the new version");
            std::thread::sleep(hold);
            p.pass(1);
            let (res, waited) = r.join().unwrap();
            assert_eq!(res, Err(Error::Timeout), "{arch:?}: two reads of 180 ms exceed one 300 ms deadline");
            assert!(waited < Duration::from_millis(340), "{arch:?}: waited {waited:?}");
        });
        p.open_gate();
        assert_eq!(s.peek(b"n"), Some(b("5")), "{arch:?}: not applied");
        assert_clean(&s);
    }
}

/// Dropping the store while an abandoned write hangs waits for that write:
/// its buffer and file stay valid until the OS returns, then the segment
/// files are removed.
#[test]
fn shutdown_waits_for_a_pending_write() {
    let dir = TempDir::new();
    let cfg = Config {
        tier: TierKind::Disk(DiskConfig {
            io: io(1, 4),
            faults: Some((7, Faults::default())),
            write_timeout: Some(Duration::from_millis(20)),
            ..DiskConfig::new(&dir.0)
        }),
        ..Config::default()
    };
    let s = Store::new(cfg);
    let c = Client::new(usize::MAX);
    s.set(&c, b"a", value(1, 1000)).unwrap();
    let p = s.fault_plan().unwrap();
    p.close_gate(false, true);
    let _open = OpenOnDrop(&p);
    assert_eq!(s.demote(b"a"), Demote::Failed(Error::Timeout));
    assert!(p.wait_gated(1, SECS));
    assert_eq!(s.tier_stats().io.orphaned, 1);
    let opener = {
        let p = p.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            assert_eq!(p.gated(), 1, "the write is still held when shutdown starts");
            p.open_gate();
        })
    };
    let started = Instant::now();
    drop(c);
    drop(s);
    let took = started.elapsed();
    opener.join().unwrap();
    assert!(took >= Duration::from_millis(120), "shutdown returned before the write completed: {took:?}");
    assert_eq!(p.counts().calls, 1, "the write ran to completion");
    let left: Vec<_> = std::fs::read_dir(&dir.0).unwrap().collect();
    assert!(left.is_empty(), "segment files left: {left:?}");
}
