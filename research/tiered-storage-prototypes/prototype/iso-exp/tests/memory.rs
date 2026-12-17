//! Global memory ownership (MEMORY-OWNERSHIP-CORRECTIONS.md): values that
//! replies hold after an overwrite, and tier-read results whose command
//! stopped waiting, stay charged on the global budget until dropped.
#![cfg(not(loom))]

mod common;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{assert_clean, open, open_arch, Backend, OpenOnDrop, TempDir};
use tierpoc::disk::DiskConfig;
use tierpoc::file::{FaultPlan, FaultyFile, Faults, SegFile};
use tierpoc::io::{IoConfig, IoKind, IoPool};
use tierpoc::tier::Wait;
use tierpoc::*;

const SECS: Duration = Duration::from_secs(10);

fn value(i: usize, len: usize) -> Bytes {
    (0..len).map(|j| (i * 31 + j * 7) as u8).collect::<Vec<u8>>().into()
}

fn b(s: &str) -> Bytes {
    s.as_bytes().into()
}

fn mem_store(cfg: Config) -> common::Fixture {
    open(Backend::Mem, cfg)
}

fn retained(s: &Store) -> (usize, usize) {
    let m = s.memory();
    (m.retained, m.retained_values)
}

fn check_resident(s: &Store) {
    assert_eq!(s.memory().resident, s.residency().hot_value_bytes, "per-shard resident counters drifted");
}

#[test]
fn overwrite_keeps_a_held_reply_charged_until_it_drops() {
    let s = mem_store(Config::default());
    let c = Client::new(usize::MAX);
    for (k, i) in [("set", 1), ("del", 2), ("demote", 3), ("incr", 4), ("append", 5), ("mset", 6)] {
        s.set(&c, k.as_bytes(), value(i, 1000)).unwrap();
    }
    s.set(&c, b"incr", b("1000")).unwrap();
    let held: Vec<Reply> = ["set", "del", "demote", "incr", "append", "mset"]
        .iter()
        .map(|k| s.get(&c, k.as_bytes()).unwrap())
        .collect();
    assert_eq!((retained(&s), s.reply_budget().used()), ((0, 0), 0), "a hot GET charges nothing globally");
    s.set(&c, b"set", value(9, 10)).unwrap();
    s.del(&c, b"del").unwrap();
    assert_eq!(s.demote(b"demote"), Demote::Done);
    s.incr(&c, b"incr", 1).unwrap();
    s.append(&c, b"append", b"x").unwrap();
    s.mset(&c, &[(b"mset", b("z"))]).unwrap();
    assert_eq!(retained(&s), (4 * 1000 + 4 + 1000, 6));
    assert_eq!(s.reply_budget().used(), 5004);
    assert_eq!(s.reap_retained(), 0, "every value is still held");
    check_resident(&s);
    let mut held = held;
    let r = held.remove(0);
    assert_eq!(r.value, Value::Bulk(value(1, 1000)), "the reply still has the old bytes");
    drop(r);
    assert_eq!(s.reap_retained(), 1000);
    assert_eq!(retained(&s), (4004, 5));
    drop(held);
    assert_eq!(s.reap_retained(), 4004);
    assert_eq!((retained(&s), s.reply_budget().used(), c.reply_bytes()), ((0, 0), 0, 0));
    check_resident(&s);
    assert_clean(&s);
}

#[test]
fn values_nobody_holds_are_not_retained() {
    let s = mem_store(Config::default());
    let c = Client::new(usize::MAX);
    for i in 0..100 {
        s.set(&c, b"k", value(i, 100)).unwrap();
        let r = s.get(&c, b"k").unwrap();
        r.write_to(&mut Vec::new());
    }
    s.del(&c, b"k").unwrap();
    s.set(&c, b"d", value(1, 100)).unwrap();
    assert_eq!(s.demote(b"d"), Demote::Done);
    assert_eq!((retained(&s), s.reply_budget().used()), ((0, 0), 0));
    check_resident(&s);
}

/// A slow consumer holds 20 hot replies whose values are then overwritten:
/// 20 KiB retained against a 16 KiB cap. Cold reads (new allocations) are
/// refused until the replies drain; hot reads, which allocate nothing, go on.
#[test]
fn slow_consumer_holding_overwritten_replies_hits_the_cap() {
    let s = mem_store(Config {
        reply_bytes_global: 16 << 10,
        ..Config::default()
    });
    let w = Client::new(usize::MAX);
    for i in 0..20 {
        s.set(&w, format!("hot{i}").as_bytes(), value(i, 1024)).unwrap();
    }
    s.set(&w, b"cold", value(99, 1024)).unwrap();
    assert_eq!(s.demote(b"cold"), Demote::Done);
    let slow = Client::new(usize::MAX);
    let mut held: Vec<Reply> = (0..20).map(|i| s.get(&slow, format!("hot{i}").as_bytes()).unwrap()).collect();
    for i in 0..20 {
        s.set(&w, format!("hot{i}").as_bytes(), value(i + 100, 1024)).unwrap();
    }
    assert_eq!(retained(&s), (20 << 10, 20));
    assert!(s.reply_budget().used() > 16 << 10, "retained memory is charged even past the cap");
    let other = Client::new(usize::MAX);
    let fetches = s.stats().fetches;
    assert_eq!(s.get(&other, b"cold").unwrap_err(), Error::ReplyLimit);
    assert_eq!(s.stats().fetches, fetches, "refused before reading");
    assert_eq!(s.get(&other, b"hot0").unwrap().value, Value::Bulk(value(100, 1024)));
    let mut out = Vec::new();
    for r in held.drain(..10) {
        r.write_to(&mut out);
    }
    assert_eq!(s.get(&other, b"cold").unwrap().value, Value::Bulk(value(99, 1024)), "the refusal reaped what was written");
    assert_eq!(retained(&s), (10 << 10, 10));
    drop(held);
    s.reap_retained();
    assert_eq!((retained(&s), s.reply_budget().used(), slow.reply_bytes()), ((0, 0), 0, 0));
    assert!(s.reply_budget().max_seen() <= 16 << 10);
    assert_clean(&s);
}

/// A promoted value is resident and in the reply at once: charged once, as
/// resident. Overwritten while the reply holds it, it is charged once more
/// as retained, not twice.
#[test]
fn a_promoted_reply_is_charged_once() {
    for promote in [Promote::Always, Promote::Never] {
        let s = mem_store(Config {
            promote,
            ..Config::default()
        });
        let c = Client::new(usize::MAX);
        s.set(&c, b"k", value(1, 1000)).unwrap();
        assert_eq!(s.demote(b"k"), Demote::Done);
        let r = s.get(&c, b"k").unwrap();
        let installed = promote == Promote::Always;
        assert_eq!(s.is_cold(b"k"), !installed);
        assert_eq!(s.reply_budget().used(), if installed { 0 } else { 1000 }, "{promote:?}");
        assert_eq!(s.memory().resident, if installed { 1000 } else { 0 });
        s.set(&c, b"k", value(2, 10)).unwrap();
        assert_eq!(s.reply_budget().used(), 1000, "{promote:?}: one charge for one allocation");
        assert_eq!(retained(&s), if installed { (1000, 1) } else { (0, 0) });
        drop(r);
        s.reap_retained();
        assert_eq!((s.reply_budget().used(), c.reply_bytes()), (0, 0));
        check_resident(&s);
        assert_clean(&s);
    }
}

/// Readers hold replies for a while, writers overwrite and delete, the
/// demoter runs. Afterwards nothing is charged twice or released twice:
/// the budget is back to exactly 0 and the resident counters match.
#[test]
fn concurrent_holders_leave_no_charge_behind() {
    let s = mem_store(Config {
        promote: Promote::Always,
        shards: 4,
        ..Config::default()
    });
    let keys: Vec<Vec<u8>> = (0..16).map(|i| format!("k{i}").into_bytes()).collect();
    std::thread::scope(|t| {
        for w in 0..4usize {
            let (s, keys) = (&s, &keys);
            t.spawn(move || {
                let c = Client::new(usize::MAX);
                let mut held = std::collections::VecDeque::new();
                let mut x = w as u64 + 1;
                for i in 0..20_000usize {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let k = &keys[(x % 16) as usize];
                    match (x >> 8) % 6 {
                        0 | 1 => held.push_back(s.get(&c, k).unwrap()),
                        2 => drop(s.set(&c, k, value(i, 64 + (x as usize % 200))).unwrap()),
                        3 => drop(s.del(&c, k).unwrap()),
                        4 => {
                            s.demote(k);
                        }
                        _ => drop(s.mget(&c, &[&keys[0], k]).unwrap()),
                    }
                    if held.len() > 8 {
                        held.pop_front();
                    }
                }
            });
        }
    });
    s.reap_retained();
    assert_eq!((retained(&s), s.reply_budget().used()), ((0, 0), 0));
    check_resident(&s);
    assert_clean(&s);
}

fn gated(arch: Arch, read_timeout: Option<Duration>) -> common::Fixture {
    open_arch(
        Backend::Disk,
        Config {
            arch,
            read_timeout,
            ..Config::default()
        },
        |d| DiskConfig {
            io: IoConfig {
                threads: 2,
                verify_writes: false,
                ..IoConfig::default()
            },
            faults: Some((7, Faults::default())),
            ..d
        },
    )
}

/// A cold read is cancelled while its I/O is held at the gate. The client's
/// charge ends at once; the global charge moves to the operation and ends
/// only after the completion has built the value and dropped it.
#[test]
fn a_cancelled_cold_read_stays_charged_until_its_result_is_dropped() {
    for arch in [Arch::A, Arch::B, Arch::C] {
        let s = gated(arch, None);
        let c = Client::new(usize::MAX);
        s.set(&c, b"k", value(1, 3000)).unwrap();
        s.set(&c, b"j", value(2, 500)).unwrap();
        s.set(&c, b"n", b("41")).unwrap();
        for k in ["k", "j", "n"] {
            s.demote(k.as_bytes());
        }
        let p = s.faults().unwrap();
        p.close_gate(true, false);
        let _open = OpenOnDrop(p);
        let cmds: [(&str, Cmd, usize); 3] = [
            ("GET", Cmd::Get(b"k"), 3000),
            ("MGET", Cmd::MGet(&[b"k", b"j"]), 3000),
            ("INCR", Cmd::Incr(b"n", 1), 2),
        ];
        for (name, cmd, charged) in cmds {
            let gone = AtomicBool::new(false);
            std::thread::scope(|t| {
                let _open_in_scope = OpenOnDrop(p);
                let r = t.spawn(|| s.run_cancellable(&c, cmd, Some(&gone)).map(|r| r.value.clone()));
                assert!(p.wait_gated(1, SECS));
                gone.store(true, SeqCst);
                assert_eq!(r.join().unwrap().unwrap_err(), Error::Cancelled, "{arch:?} {name}");
            });
            assert_eq!(c.reply_bytes(), 0, "{arch:?} {name}");
            assert_eq!(s.reply_budget().used(), charged, "{arch:?} {name}: the in-flight read keeps its charge");
            let io = s.tier_stats().io;
            assert_eq!((io.orphaned, io.results), (1, 0), "{arch:?} {name}");
            assert_eq!(s.memory().tier_reads, charged);
            p.pass(1);
            assert!(s.wait_idle(SECS));
            assert_eq!(s.reply_budget().used(), 0, "{arch:?} {name}: released once the result was dropped");
            assert_eq!(s.tier_stats().io.orphaned, 0);
        }
        p.open_gate();
        assert_eq!(s.peek(b"n"), Some(b("41")), "{arch:?}: the cancelled INCR was not applied");
        let slow = Client::new(usize::MAX);
        let r = s.get(&slow, b"k").unwrap();
        assert_eq!(s.reply_budget().used(), 3000, "{arch:?}: a delivered result stays charged in its reply");
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(s.reply_budget().used(), 3000);
        drop(r);
        assert_eq!((s.reply_budget().used(), slow.reply_bytes()), (0, 0));
        assert_clean(&s);
    }
}

/// Completed results the caller has not taken are counted apart from
/// operations in flight, and are freed whether taken or dropped.
#[test]
fn completed_results_are_counted_apart_from_in_flight_ops() {
    let dir = TempDir::new();
    let path = dir.0.join("f");
    std::fs::write(&path, vec![7u8; 4096]).unwrap();
    let plan = FaultPlan::new(1, Faults::default());
    let file: Arc<dyn SegFile> = Arc::new(FaultyFile::new(std::fs::File::open(&path).unwrap(), plan.clone()));
    let pool = IoPool::new(IoConfig {
        threads: 1,
        ..IoConfig::default()
    });
    let settled = |want: (usize, usize, usize)| {
        let end = Instant::now() + SECS;
        loop {
            let st = pool.stats();
            if (st.live_ops, st.orphaned, st.results) == want {
                return st;
            }
            assert!(Instant::now() < end, "{st:?}");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    let p = pool.try_submit(file.clone(), 0, IoKind::Read, 4096, |_| {}, None, None).unwrap();
    let st = settled((0, 0, 1));
    assert_eq!(st.result_bytes, 4096, "completed, permits back, result not taken");
    assert_eq!(p.wait(Wait::default()).unwrap().len(), 4096);
    assert_eq!((pool.stats().results, pool.stats().result_bytes), (0, 0));

    let p = pool.try_submit(file.clone(), 0, IoKind::Read, 4096, |_| {}, None, None).unwrap();
    settled((0, 0, 1));
    drop(p);
    assert_eq!((pool.stats().results, pool.stats().result_bytes), (0, 0), "an unread result is freed with its handle");

    plan.close_gate(true, false);
    let _open = OpenOnDrop(&plan);
    let p = pool.try_submit(file.clone(), 0, IoKind::Read, 4096, |_| {}, None, None).unwrap();
    assert!(plan.wait_gated(1, SECS));
    let w = Wait {
        cancel: None,
        deadline: Some(Instant::now() + Duration::from_millis(10)),
    };
    assert_eq!(p.wait(w).unwrap_err(), Error::Timeout);
    let st = pool.stats();
    assert_eq!((st.live_ops, st.orphaned, st.results, st.abandoned), (1, 1, 0, 1), "in flight, not a result");
    assert_eq!(pool.admitted(), (1, 4096, 1), "the orphan still holds its admission");
    plan.open_gate();
    let st = settled((0, 0, 0));
    assert_eq!((st.result_bytes, pool.admitted()), (0, (0, 0, 0)));
}
