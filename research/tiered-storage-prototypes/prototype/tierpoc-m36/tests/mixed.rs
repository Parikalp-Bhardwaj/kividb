//! A-style and C-style commands on one store (`Arch::Mixed`, `run_as`).
//! See MIXED-ARCHITECTURE-VALIDATION.md.
#![cfg(not(loom))]

mod common;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use common::{assert_clean, open_arch, Backend, OpenOnDrop};
use tierpoc::*;

const SECS: Duration = Duration::from_secs(10);
const A: Arch = Arch::A;
const C: Arch = Arch::C;

fn mixed() -> Config {
    Config {
        arch: Arch::Mixed,
        ..Config::default()
    }
}

/// A disk store whose reads the test can hold at a gate.
fn gated() -> common::Fixture {
    open_arch(Backend::Disk, mixed(), |d| tierpoc::disk::DiskConfig {
        io: tierpoc::io::IoConfig {
            threads: 2,
            verify_writes: false,
            ..tierpoc::io::IoConfig::default()
        },
        faults: Some((7, tierpoc::file::Faults::default())),
        ..d
    })
}

fn value(i: usize, len: usize) -> Bytes {
    (0..len).map(|j| (i * 31 + j * 7) as u8).collect::<Vec<u8>>().into()
}

fn run<'c>(s: &Store, c: &'c Client, arch: Arch, cmd: Cmd) -> Result<Reply<'c>, Error> {
    s.run_as(c, arch, cmd, None)
}

fn bulk(r: Result<Reply, Error>) -> Option<Bytes> {
    match r.unwrap().value.clone() {
        Value::Bulk(b) => Some(b),
        Value::Nil => None,
        other => panic!("{other:?}"),
    }
}

/// A's fallback holds its pin across a read held at the gate. A C-style SET
/// still runs, the demoter is refused for the whole read, and the A command
/// returns the value the SET wrote (the key was hot at its handler).
#[test]
fn a_pin_blocks_demotion_but_not_c_writes() {
    let s = gated();
    let c = Client::new(usize::MAX);
    run(&s, &c, C, Cmd::Set(b"k", value(1, 500))).unwrap();
    assert_eq!(s.demote(b"k"), Demote::Done);
    let p = s.faults().unwrap();
    p.close_gate(true, false);
    let _open = OpenOnDrop(p);
    std::thread::scope(|t| {
        let _open_in_scope = OpenOnDrop(p);
        let a = t.spawn(|| bulk(s.run_fallback(&c, Cmd::Get(b"k"))));
        assert!(p.wait_gated(1, SECS));
        run(&s, &c, C, Cmd::Set(b"k", value(2, 500))).unwrap();
        assert_eq!(s.demote(b"k"), Demote::Pinned, "the demoter ignored an A pin");
        assert_eq!(bulk(run(&s, &c, C, Cmd::Get(b"k"))), Some(value(2, 500)));
        p.open_gate();
        assert_eq!(a.join().unwrap(), Some(value(2, 500)));
    });
    assert_eq!(s.demote(b"k"), Demote::Done);
    assert_eq!(s.stats().cold_in_handler, 0);
    assert_clean(&s);
}

/// A C-style GET captures a cold version and its extent; A-style SET, DEL,
/// SET and two demotions run during its read. It still returns the value
/// at the capture, and the old record is freed only after the read.
#[test]
fn c_capture_survives_a_writes_and_demotions() {
    let s = gated();
    let c = Client::new(usize::MAX);
    run(&s, &c, A, Cmd::Set(b"k", value(1, 700))).unwrap();
    assert_eq!(s.demote(b"k"), Demote::Done);
    let p = s.faults().unwrap();
    p.close_gate(true, false);
    let _open = OpenOnDrop(p);
    std::thread::scope(|t| {
        let _open_in_scope = OpenOnDrop(p);
        let g = t.spawn(|| bulk(run(&s, &c, C, Cmd::Get(b"k"))));
        assert!(p.wait_gated(1, SECS));
        run(&s, &c, A, Cmd::Set(b"k", value(2, 700))).unwrap();
        assert_eq!(s.demote(b"k"), Demote::Done, "a C read pins nothing");
        assert_eq!(run(&s, &c, A, Cmd::Del(b"k")).unwrap().value, Value::Int(1));
        run(&s, &c, A, Cmd::Set(b"k", value(3, 700))).unwrap();
        assert_eq!(s.demote(b"k"), Demote::Done);
        assert_eq!(s.tier_stats().live_extents, 2, "the captured extent outlives the index's ref");
        p.open_gate();
        assert_eq!(g.join().unwrap(), Some(value(1, 700)), "C GET linearizes at its capture");
    });
    assert_eq!(s.tier_stats().live_extents, 1);
    assert_eq!(bulk(run(&s, &c, A, Cmd::Get(b"k"))), Some(value(3, 700)));
    assert_clean(&s);
}

/// INCR and APPEND from both protocols on one key while the demoter runs:
/// every command applies once.
#[test]
fn rmw_of_both_protocols_on_one_key_apply_once() {
    for b in [Backend::Mem, Backend::Disk] {
        let s = open_arch(b, Config { max_rounds: 2, ..mixed() }, |d| d);
        let c = Client::new(usize::MAX);
        s.set(&c, b"n", &b"0"[..]).unwrap();
        s.set(&c, b"a", &b""[..]).unwrap();
        let per = if b == Backend::Mem { 3000 } else { 300 };
        let stop = AtomicBool::new(false);
        let lens = std::thread::scope(|t| {
            t.spawn(|| {
                while !stop.load(SeqCst) {
                    s.demote(b"n");
                    s.demote(b"a");
                }
            });
            let workers: Vec<_> = [A, C, A, C]
                .into_iter()
                .map(|arch| {
                    let s = &s;
                    t.spawn(move || {
                        let c = Client::new(usize::MAX);
                        let mut lens = Vec::with_capacity(per);
                        for _ in 0..per {
                            if b == Backend::Disk {
                                std::thread::sleep(Duration::from_micros(200));
                            }
                            run(s, &c, arch, Cmd::Incr(b"n", 1)).unwrap();
                            match run(s, &c, arch, Cmd::Append(b"a", b"x")).unwrap().value.clone() {
                                Value::Int(n) => lens.push(n),
                                other => panic!("{other:?}"),
                            }
                        }
                        lens
                    })
                })
                .collect();
            let joined: Vec<_> = workers.into_iter().map(|w| w.join()).collect();
            stop.store(true, SeqCst);
            joined.into_iter().flat_map(|j| j.unwrap()).collect::<Vec<i64>>()
        });
        let total = 4 * per as i64;
        assert_eq!(s.peek(b"n").unwrap()[..], *total.to_string().as_bytes(), "{b:?}: lost or doubled INCR");
        let mut lens = lens;
        lens.sort_unstable();
        assert_eq!(lens, (1..=total).collect::<Vec<_>>(), "{b:?}: two APPENDs saw the same length");
        let st = s.stats();
        assert_eq!(st.cold_in_handler, 0);
        eprintln!("[mixed rmw {b:?}] {total} INCR + {total} APPEND; fetches {}, retries {}, fallbacks {}", st.fetches, st.retries, st.fallbacks);
        assert_clean(&s);
    }
}

/// Replies of both protocols that hold hot values, cold reads and MGETs,
/// then overwritten by the other protocol: one budget, charged once each.
#[test]
fn held_replies_of_both_protocols_share_one_budget() {
    let s = open_arch(Backend::Mem, mixed(), |d| d);
    let c = Client::new(usize::MAX);
    for (i, k) in ["h1", "h2", "c1", "c2", "m1", "m2"].iter().enumerate() {
        s.set(&c, k.as_bytes(), value(i, 1000)).unwrap();
    }
    for k in ["c1", "c2", "m2"] {
        assert_eq!(s.demote(k.as_bytes()), Demote::Done);
    }
    let held = vec![
        run(&s, &c, A, Cmd::Get(b"h1")).unwrap(),
        run(&s, &c, C, Cmd::Get(b"h2")).unwrap(),
        run(&s, &c, A, Cmd::Get(b"c1")).unwrap(),
        run(&s, &c, C, Cmd::Get(b"c2")).unwrap(),
        run(&s, &c, A, Cmd::MGet(&[b"m1", b"m2"])).unwrap(),
        run(&s, &c, C, Cmd::MGet(&[b"m1", b"m2"])).unwrap(),
    ];
    let m = s.memory();
    assert_eq!((m.retained, m.tier_reads), (0, 4000), "hot values cost nothing extra; 4 cold reads are charged");
    run(&s, &c, C, Cmd::Set(b"h1", value(9, 10))).unwrap();
    run(&s, &c, A, Cmd::Del(b"h2")).unwrap();
    run(&s, &c, C, Cmd::MSet(&[(b"m1", value(9, 10))])).unwrap();
    assert_eq!(s.demote(b"h1"), Demote::Done, "not held: the new value is demoted");
    let m = s.memory();
    assert_eq!((m.retained, m.retained_values, m.tier_reads), (3000, 3, 4000));
    assert_eq!(s.reply_budget().used(), 7000);
    assert_eq!(c.reply_bytes(), 8000, "every reply byte, hot or cold, on the client");
    assert_eq!(m.resident, s.residency().hot_value_bytes);
    drop(held);
    assert_eq!(s.reap_retained(), 3000);
    assert_eq!((s.reply_budget().used(), c.reply_bytes(), s.memory().retained), (0, 0, 0));
    assert_clean(&s);
}

/// A cancelled cold read of one protocol while the other overwrites, deletes
/// and re-demotes the key: the orphaned read keeps its extent and charge
/// until it completes, then everything is released.
#[test]
fn cancelled_reads_across_protocols_release_everything() {
    for (read, write) in [(A, C), (C, A)] {
        let s = gated();
        let c = Client::new(usize::MAX);
        run(&s, &c, write, Cmd::Set(b"k", value(1, 2000))).unwrap();
        assert_eq!(s.demote(b"k"), Demote::Done);
        let p = s.faults().unwrap();
        p.close_gate(true, false);
        let _open = OpenOnDrop(p);
        let gone = AtomicBool::new(false);
        std::thread::scope(|t| {
            let _open_in_scope = OpenOnDrop(p);
            let r = t.spawn(|| s.run_as(&c, read, Cmd::Get(b"k"), Some(&gone)).map(|r| r.value.clone()));
            assert!(p.wait_gated(1, SECS));
            gone.store(true, SeqCst);
            assert_eq!(r.join().unwrap().unwrap_err(), Error::Cancelled, "{read:?} read");
        });
        run(&s, &c, write, Cmd::Del(b"k")).unwrap();
        run(&s, &c, write, Cmd::Set(b"k", value(2, 2000))).unwrap();
        assert_eq!(s.demote(b"k"), Demote::Done);
        assert_eq!(s.reply_budget().used(), 2000, "{read:?}: the orphan keeps its charge");
        assert_eq!(s.tier_stats().live_extents, 2, "{read:?}: and its extent");
        p.open_gate();
        assert!(s.wait_idle(SECS));
        assert_eq!((s.reply_budget().used(), c.reply_bytes()), (0, 0));
        assert_eq!(s.tier_stats().live_extents, 1);
        assert_eq!(bulk(run(&s, &c, read, Cmd::Get(b"k"))), Some(value(2, 2000)));
        assert_clean(&s);
    }
}
