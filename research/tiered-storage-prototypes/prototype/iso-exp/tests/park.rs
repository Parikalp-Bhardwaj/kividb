//! Parked cold reads (`src/park.rs`): the worker starts the read and leaves;
//! permits, buffers, extent refs and the reply charge stay with the
//! operation until it completes, whether the command resumes or cancels.
#![cfg(not(loom))]

mod common;

use std::sync::mpsc;
use std::time::Duration;

use common::{assert_clean, open_arch, Backend, Fixture, OpenOnDrop};
use tierpoc::disk::DiskConfig;
use tierpoc::file::Faults;
use tierpoc::io::IoConfig;
use tierpoc::park::{Captured, Lookup, ParkLimit};
use tierpoc::*;

const SECS: Duration = Duration::from_secs(10);

fn value(i: usize, len: usize) -> Bytes {
    (0..len).map(|j| (i * 31 + j * 7) as u8).collect::<Vec<u8>>().into()
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i}").into_bytes()
}

fn store(max_ops: usize, max_memory: Option<usize>) -> Fixture {
    store_with(max_ops, 64, max_memory)
}

fn store_with(max_ops: usize, max_buffers: usize, max_memory: Option<usize>) -> Fixture {
    let s = open_arch(
        Backend::Disk,
        Config {
            arch: Arch::B,
            max_memory,
            ..Config::default()
        },
        |d| DiskConfig {
            io: IoConfig {
                threads: 2,
                max_ops,
                max_buffers,
                max_bytes: 64 << 10,
                ..IoConfig::default()
            },
            faults: Some((7, Faults::default())),
            ..d
        },
    );
    let c = Client::new(usize::MAX);
    for i in 0..4 {
        s.set(&c, &key(i), value(i, 1000)).unwrap();
        assert_eq!(s.demote(&key(i)), Demote::Done);
    }
    s
}

fn cold<'s>(s: &'s Store, k: &[u8]) -> Captured<'s> {
    match s.lookup(k) {
        Lookup::Cold(c) => c,
        Lookup::Value(_) => panic!("{k:?} is not cold"),
    }
}

fn notifier() -> (Box<dyn FnOnce() + Send>, mpsc::Receiver<()>) {
    let (tx, rx) = mpsc::channel();
    (Box::new(move || tx.send(()).unwrap()), rx)
}

#[test]
fn parked_get_resumes_with_the_value_and_frees_everything() {
    let s = store(8, None);
    let c = Client::new(usize::MAX);
    let (on_done, rx) = notifier();
    let p = s.park(&c, &key(1), cold(&s, &key(1)), on_done).unwrap();
    rx.recv_timeout(SECS).unwrap();
    assert!(p.is_ready());
    let r = p.resume().unwrap();
    assert_eq!(r.value, Value::Bulk(value(1, 1000)));
    assert_eq!(s.reply_budget().used(), 1000, "the reply keeps the read's charge");
    drop(r);
    assert_eq!(s.reply_budget().used(), 0);
    assert_eq!(c.reply_bytes(), 0);
    assert_clean(&s);
}

#[test]
fn value_is_the_one_seen_at_capture() {
    let s = store(8, None);
    let c = Client::new(usize::MAX);
    let plan = s.fault_plan().unwrap();
    plan.close_gate(true, false);
    let _open = OpenOnDrop(&plan);
    let (on_done, rx) = notifier();
    let p = s.park(&c, &key(2), cold(&s, &key(2)), on_done).unwrap();
    assert!(plan.wait_gated(1, SECS));
    s.set(&c, &key(2), value(99, 10)).unwrap();
    s.del(&c, &key(2)).unwrap();
    plan.open_gate();
    rx.recv_timeout(SECS).unwrap();
    assert_eq!(p.resume().unwrap().value, Value::Bulk(value(2, 1000)));
    assert_clean(&s);
}

#[test]
fn cancelled_parked_read_keeps_its_resources_until_the_io_completes() {
    // One op slot, then one buffer: whichever the orphan held must stay taken.
    for (max_ops, max_buffers) in [(1, 8), (8, 1)] {
        let s = store_with(max_ops, max_buffers, Some(64 << 20));
        let c = Client::new(usize::MAX);
        let plan = s.fault_plan().unwrap();
        let before = s.memory();
        assert_eq!(before.tier_reads, 0);
        plan.close_gate(true, false);
        let _open = OpenOnDrop(&plan);
        let (on_done, rx) = notifier();
        let p = s.park(&c, &key(3), cold(&s, &key(3)), on_done).unwrap();
        assert!(plan.wait_gated(1, SECS));
        p.cancel();

        let io = s.tier_stats().io;
        assert_eq!((io.live_ops, io.live_bufs, io.orphaned), (1, 1, 1), "the stalled read keeps its slot and buffer");
        let (d, _rx) = notifier();
        assert_eq!(s.park(&c, &key(2), cold(&s, &key(2)), d).err(), Some(Error::Busy), "ops {max_ops}, buffers {max_buffers}");
        assert_eq!(s.memory().tier_reads, 1000, "the charge moved to the operation");
        assert_eq!(c.reply_bytes(), 0, "the client's reservation ended with the command");
        assert!(!s.leaks().is_empty(), "the operation still holds an extent ref");

        plan.open_gate();
        rx.recv_timeout(SECS).unwrap();
        assert_clean(&s);
        let io = s.tier_stats().io;
        assert_eq!((io.live_ops, io.live_bufs, io.orphaned, io.results), (0, 0, 0, 0));
        assert_eq!(s.memory().tier_reads, 0);
        assert_eq!(s.memory().total, before.total);
        assert_eq!(s.stats().cancelled, 1);
    }
}

#[test]
fn cancel_after_completion_drops_the_result_and_its_charge() {
    let s = store(8, None);
    let c = Client::new(usize::MAX);
    let (on_done, rx) = notifier();
    let p = s.park(&c, &key(0), cold(&s, &key(0)), on_done).unwrap();
    rx.recv_timeout(SECS).unwrap();
    assert_eq!(s.tier_stats().io.results, 1);
    p.cancel();
    let io = s.tier_stats().io;
    assert_eq!((io.results, io.result_bytes, io.orphaned), (0, 0, 0));
    assert_eq!(s.reply_budget().used(), 0);
    assert_clean(&s);
}

#[test]
fn saturated_pool_refuses_with_busy_and_takes_nothing() {
    let s = store(2, None);
    let c = Client::new(usize::MAX);
    let plan = s.fault_plan().unwrap();
    plan.close_gate(true, false);
    let _open = OpenOnDrop(&plan);
    let (d0, rx0) = notifier();
    let (d1, rx1) = notifier();
    let p0 = s.park(&c, &key(0), cold(&s, &key(0)), d0).unwrap();
    let p1 = s.park(&c, &key(1), cold(&s, &key(1)), d1).unwrap();
    assert!(plan.wait_gated(2, SECS));
    for _ in 0..5 {
        let (d, _rx) = notifier();
        assert_eq!(s.park(&c, &key(2), cold(&s, &key(2)), d).err(), Some(Error::Busy));
    }
    assert_eq!(s.reply_budget().used(), 2000, "refused reads reserved nothing");
    assert_eq!(c.reply_bytes(), 2000);
    assert_eq!(s.tier_stats().io.busy, 5);
    assert_eq!(s.stats().busy, 5);

    plan.open_gate();
    rx0.recv_timeout(SECS).unwrap();
    rx1.recv_timeout(SECS).unwrap();
    assert_eq!(p0.resume().unwrap().value, Value::Bulk(value(0, 1000)));
    assert_eq!(p1.resume().unwrap().value, Value::Bulk(value(1, 1000)));
    assert_eq!(s.reply_budget().used(), 0);
    assert_clean(&s);
}

#[test]
fn park_limit_is_a_hard_bound() {
    let l = ParkLimit::new(2);
    assert!(l.try_take());
    assert!(l.try_take());
    assert!(!l.try_take());
    assert_eq!((l.now(), l.peak(), l.refused()), (2, 2, 1));
    l.put();
    assert!(l.try_take());
    l.put();
    l.put();
    assert_eq!(l.now(), 0);
}

#[test]
fn corrupt_record_resumes_as_an_error() {
    let s = store(8, None);
    let c = Client::new(usize::MAX);
    assert!(s.corrupt_record(&key(1), 40, 0x10));
    let (on_done, rx) = notifier();
    let p = s.park(&c, &key(1), cold(&s, &key(1)), on_done).unwrap();
    rx.recv_timeout(SECS).unwrap();
    assert_eq!(p.resume().err(), Some(Error::Corrupt));
    assert_eq!(s.reply_budget().used(), 0);
    assert_eq!(s.stats().corrupt, 1);
    assert_clean(&s);
}
