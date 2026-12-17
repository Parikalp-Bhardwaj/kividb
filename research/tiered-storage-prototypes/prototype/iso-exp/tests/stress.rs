//! Real threads, fixed seeds. Clients run commands on a few keys while a
//! demoter thread demotes them; every history is checked with
//! `tierpoc::checker`. Each test runs on the in-memory tier and on the disk
//! tier (with injected short transfers and EINTR). Thread interleaving is up
//! to the OS, so a seed fixes the operations, not the schedule.
#![cfg(not(loom))]

mod common;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use common::{open_with, Backend, Fixture};
use tierpoc::checker::{kv, linearizable, Kind, Op};
use tierpoc::file::Faults;
use tierpoc::*;

/// Both tiers, or the one named by `TIERPOC_BACKENDS=mem|disk`.
fn backends() -> Vec<Backend> {
    match std::env::var("TIERPOC_BACKENDS").as_deref() {
        Ok("mem") => vec![Backend::Mem],
        Ok("disk") => vec![Backend::Disk],
        _ => vec![Backend::Mem, Backend::Disk],
    }
}

/// Seeds per configuration: `TIERPOC_SEEDS`, 20 by default.
fn seeds() -> u64 {
    std::env::var("TIERPOC_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(20)
}

/// A disk demotion takes far longer than a command, so on disk the clients
/// pause between commands; otherwise a history ends before anything is cold.
fn pace(b: Backend) {
    if b == Backend::Disk {
        std::thread::sleep(Duration::from_micros(50));
    }
}

/// The disk tier here also shortens transfers and injects EINTR, which the
/// I/O layer must hide.
fn store(b: Backend, cfg: Config) -> Arc<Fixture> {
    store_with(b, cfg, Faults::default())
}

fn store_with(b: Backend, cfg: Config, extra: Faults) -> Arc<Fixture> {
    Arc::new(open_with(b, cfg, |d| tierpoc::disk::DiskConfig {
        faults: Some((
            11,
            Faults {
                short_pct: 20,
                eintr_pct: 10,
                ..extra
            },
        )),
        ..d
    }))
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn int(v: &Value) -> Option<i64> {
    match v {
        Value::Nil => None,
        Value::Bulk(b) => Some(std::str::from_utf8(b).unwrap().parse().unwrap()),
        other => panic!("unexpected {other:?}"),
    }
}

const KEYS: usize = 4;
const CLIENTS: u64 = 4;
const OPS: usize = 300;

/// Runs one recorded history and checks it. Returns the store's stats.
fn history(b: Backend, cfg: Config, seed: u64) -> StatsSnapshot {
    let s = store(b, cfg);
    let keys: Vec<Vec<u8>> = (0..KEYS).map(|i| format!("key{i}").into_bytes()).collect();
    let setup = Client::new(usize::MAX);
    for k in &keys {
        s.set(&setup, k, &b"0"[..]).unwrap();
    }
    let clock = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));

    let demoter = {
        let (s, stop, keys) = (s.clone(), stop.clone(), keys.clone());
        std::thread::spawn(move || {
            let mut rng = Rng::new(seed ^ 0xdead);
            let mut n = 0u64;
            while !stop.load(SeqCst) {
                s.demote(&keys[rng.below(KEYS as u64) as usize]);
                n += 1;
                if n % 8 == 0 {
                    s.tick();
                }
            }
        })
    };

    let clients: Vec<_> = (0..CLIENTS)
        .map(|id| {
            let (s, clock, keys) = (s.clone(), clock.clone(), keys.clone());
            std::thread::spawn(move || {
                let c = Client::new(usize::MAX);
                let mut rng = Rng::new(seed * 1000 + id);
                let mut log: Vec<(usize, Op)> = Vec::with_capacity(OPS);
                for _ in 0..OPS {
                    pace(b);
                    let k = rng.below(KEYS as u64) as usize;
                    let key = &keys[k];
                    let roll = rng.below(100);
                    let call = clock.fetch_add(1, SeqCst);
                    let kind = if roll < 40 {
                        Kind::Get(int(&s.get(&c, key).unwrap().value))
                    } else if roll < 65 {
                        let v = rng.below(1000) as i64;
                        s.set(&c, key, v.to_string().as_bytes()).unwrap();
                        Kind::Set(v)
                    } else if roll < 75 {
                        Kind::Del(s.del(&c, key).unwrap().value == Value::Int(1))
                    } else {
                        let by = 1 + rng.below(5) as i64;
                        let Value::Int(n) = s.incr(&c, key, by).unwrap().value else { unreachable!() };
                        Kind::Incr(by, n)
                    };
                    let ret = clock.fetch_add(1, SeqCst);
                    log.push((k, Op { kind, call, ret }));
                }
                log
            })
        })
        .collect();

    let mut per_key: Vec<Vec<Op>> = vec![Vec::new(); KEYS];
    for c in clients {
        for (k, op) in c.join().unwrap() {
            per_key[k].push(op);
        }
    }
    stop.store(true, SeqCst);
    demoter.join().unwrap();

    for (k, ops) in per_key.iter().enumerate() {
        assert!(linearizable(Some(0), ops), "seed {seed}: history of key{k} is not linearizable");
    }
    let st = s.stats();
    assert_eq!(st.cold_in_handler, 0);
    assert_eq!(st.corrupt, 0);
    assert!(s.leaks().is_empty(), "{:?}", s.leaks());
    st
}

fn histories(name: &str, cfg: Config) {
    for b in backends() {
        let mut fetched = 0;
        let mut demoted = 0;
        for seed in 1..=seeds() {
            let st = history(b, cfg.clone(), seed);
            fetched += st.fetches;
            demoted += st.demoted + st.demoted_clean;
        }
        eprintln!("[{name} {b:?}] {} histories x {KEYS} keys linearizable; fetches {fetched}, demotions {demoted}", seeds());
    }
}

fn tiered(promote: Promote) -> Config {
    Config {
        shards: 4,
        promote,
        ..Config::default()
    }
}

#[test]
fn linearizable_with_direct_reads() {
    histories("never", tiered(Promote::Never));
}

#[test]
fn linearizable_with_promotion_and_clean_copy() {
    histories("always+clean", tiered(Promote::Always));
}

#[test]
fn linearizable_with_promotion_without_clean_copy() {
    histories(
        "always-noclean",
        Config {
            keep_clean_copy: false,
            ..tiered(Promote::Always)
        },
    );
}

#[test]
fn linearizable_with_second_miss_promotion() {
    histories("second-miss+clean", tiered(Promote::OnSecondMiss));
}

#[test]
fn linearizable_when_every_command_falls_back() {
    histories(
        "max_rounds=1",
        Config {
            max_rounds: 1,
            ..tiered(Promote::Always)
        },
    );
}

#[test]
fn linearizable_in_ram_modes() {
    for mode in [Mode::Ram, Mode::RamNoPin] {
        histories(&format!("{mode:?}"), Config { mode, ..tiered(Promote::Never) });
    }
}

/// Keys that land in distinct shards.
fn spread_keys(s: &Store, n: usize) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    for i in 0.. {
        let k = format!("m{i}").into_bytes();
        if out.iter().all(|o| s.shard_index(o) != s.shard_index(&k)) {
            out.push(k);
            if out.len() == n {
                return out;
            }
        }
    }
    unreachable!()
}

#[test]
fn mget_never_sees_half_an_mset() {
    for (b, promote) in backends().into_iter().flat_map(|b| [Promote::Never, Promote::Always, Promote::OnSecondMiss].map(|p| (b, p))) {
        let s = store(b, tiered(promote));
        let keys = spread_keys(&s, 3);
        let stop = Arc::new(AtomicBool::new(false));
        let mut threads = Vec::new();
        for w in 0..2u64 {
            let (s, keys) = (s.clone(), keys.clone());
            threads.push(std::thread::spawn(move || {
                let c = Client::new(usize::MAX);
                for i in 0..3000u64 {
                    pace(b);
                    let v: Bytes = (w * 1_000_000 + i).to_string().as_bytes().into();
                    let pairs: Vec<(&[u8], Bytes)> = keys.iter().map(|k| (&k[..], v.clone())).collect();
                    s.mset(&c, &pairs).unwrap();
                }
            }));
        }
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (s, keys) = (s.clone(), keys.clone());
                std::thread::spawn(move || {
                    let c = Client::new(usize::MAX);
                    let refs: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
                    for _ in 0..3000 {
                        pace(b);
                        let Value::Multi(v) = s.mget(&c, &refs).unwrap().value.clone() else { unreachable!() };
                        assert!(v.iter().all(|x| *x == v[0]), "MGET saw a partial MSET: {v:?}");
                    }
                })
            })
            .collect();
        let demoter = {
            let (s, keys, stop) = (s.clone(), keys.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut rng = Rng::new(7);
                while !stop.load(SeqCst) {
                    s.demote(&keys[rng.below(3) as usize]);
                }
            })
        };
        for t in threads.into_iter().chain(readers) {
            t.join().unwrap();
        }
        stop.store(true, SeqCst);
        demoter.join().unwrap();
        let st = s.stats();
        assert_eq!(st.cold_in_handler + st.corrupt, 0);
        assert!(s.leaks().is_empty(), "{:?}", s.leaks());
        eprintln!("[mget/mset {b:?} {promote:?}] fetches {}, direct replies {}, installs {}", st.fetches, st.direct_replies, st.installs);
    }
}

#[test]
fn mset_in_opposite_orders_does_not_deadlock() {
    let s = store(Backend::Mem, tiered(Promote::Never));
    let keys = spread_keys(&s, 3);
    let (tx, rx) = mpsc::channel();
    for reverse in [false, true] {
        let (s, mut keys, tx) = (s.clone(), keys.clone(), tx.clone());
        if reverse {
            keys.reverse();
        }
        std::thread::spawn(move || {
            let c = Client::new(usize::MAX);
            for i in 0..20_000u64 {
                let v: Bytes = i.to_string().as_bytes().into();
                let pairs: Vec<(&[u8], Bytes)> = keys.iter().map(|k| (&k[..], v.clone())).collect();
                s.mset(&c, &pairs).unwrap();
            }
            tx.send(()).unwrap();
        });
    }
    for _ in 0..2 {
        rx.recv_timeout(Duration::from_secs(20))
            .expect("deadlock: MSETs in opposite key order did not finish");
    }
}

/// Not a pass/fail test: how often the known-wrong entry pin breaks I5 on
/// real threads, for comparison with the Loom result.
#[test]
fn entry_pin_variant_under_real_threads() {
    let mut hits = 0;
    let mut ops = 0;
    for seed in 1..=20u64 {
        let s = Arc::new(Store::new(Config {
            pins: PinKind::Entry,
            ..tiered(Promote::Never)
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let demoter = {
            let (s, stop) = (s.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(SeqCst) {
                    s.demote(b"k");
                }
            })
        };
        let threads: Vec<_> = (0..CLIENTS)
            .map(|id| {
                let s = s.clone();
                std::thread::spawn(move || {
                    let c = Client::new(usize::MAX);
                    let mut rng = Rng::new(seed * 100 + id);
                    let mut bad = 0;
                    for _ in 0..5000 {
                        if rng.below(2) == 0 {
                            s.set(&c, b"k", &b"v"[..]).unwrap();
                        } else if matches!(s.get(&c, b"k"), Err(Error::ColdInHandler)) {
                            bad += 1;
                        }
                    }
                    bad
                })
            })
            .collect();
        hits += threads.into_iter().map(|t| t.join().unwrap()).sum::<u64>();
        ops += CLIENTS * 5000;
        stop.store(true, SeqCst);
        demoter.join().unwrap();
    }
    eprintln!("[entry-pin real threads] {hits} handler-saw-cold errors in {ops} ops");
}

const MIXED_KEYS: usize = 3;
const MIXED_OPS: usize = 100;

fn bytes_of(v: &Option<Bytes>) -> kv::Val {
    v.as_ref().map(|b| b.to_vec())
}

/// GET, SET, DEL, INCR, APPEND, MGET and MSET on three keys, checked as one
/// object so MGET/MSET atomicity is part of linearizability. With read
/// faults, a command that fails with `Io` or `Corrupt` is recorded as
/// `Failed`, a no-op: the check then shows it changed nothing. With
/// `Arch::Mixed`, each command picks A, B or C at random. Returns the stats
/// and the number of failed commands.
fn mixed_history(b: Backend, cfg: Config, seed: u64, faults: Faults) -> (StatsSnapshot, usize) {
    let s = store_with(b, cfg, faults);
    let keys: Vec<Vec<u8>> = (0..MIXED_KEYS).map(|i| format!("mk{i}").into_bytes()).collect();
    let clock = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let demoter = {
        let (s, stop, keys) = (s.clone(), stop.clone(), keys.clone());
        std::thread::spawn(move || {
            let mut rng = Rng::new(seed ^ 0xbeef);
            while !stop.load(SeqCst) {
                s.demote(&keys[rng.below(MIXED_KEYS as u64) as usize]);
                s.tick();
            }
        })
    };
    let (tx, rx) = mpsc::channel();
    for id in 0..CLIENTS {
        let (s, clock, keys, tx) = (s.clone(), clock.clone(), keys.clone(), tx.clone());
        std::thread::spawn(move || {
            let c = Client::new(usize::MAX);
            let mut rng = Rng::new(seed * 7919 + id);
            let mut log = Vec::with_capacity(MIXED_OPS);
            let mut failed = 0;
            let mixed = s.config().arch == Arch::Mixed;
            for _ in 0..MIXED_OPS {
                pace(b);
                let arch = if mixed { [Arch::A, Arch::B, Arch::C][rng.below(3) as usize] } else { Arch::A };
                let run = |cmd: Cmd| if mixed { s.run_as(&c, arch, cmd, None) } else { s.run(&c, cmd) };
                let k = rng.below(MIXED_KEYS as u64) as usize;
                let j = rng.below(MIXED_KEYS as u64) as usize;
                let roll = rng.below(100);
                let num = rng.below(1000).to_string().into_bytes();
                let call = clock.fetch_add(1, SeqCst);
                let kind = if roll < 25 {
                    match run(Cmd::Get(&keys[k])) {
                        Err(Error::Io | Error::Corrupt) => {
                            failed += 1;
                            kv::Kind::Failed
                        }
                        r => {
                            let r = r.unwrap();
                            match r.value.clone() {
                                Value::Nil => kv::Kind::Get(k, None),
                                Value::Bulk(b) => kv::Kind::Get(k, Some(b.to_vec())),
                                other => panic!("{other:?}"),
                            }
                        }
                    }
                } else if roll < 40 {
                    run(Cmd::Set(&keys[k], num.clone().into())).unwrap();
                    kv::Kind::Set(k, num)
                } else if roll < 50 {
                    kv::Kind::Del(k, run(Cmd::Del(&keys[k])).unwrap().value == Value::Int(1))
                } else if roll < 65 {
                    let by = 1 + rng.below(5) as i64;
                    match run(Cmd::Incr(&keys[k], by)) {
                        Ok(r) => match r.value {
                            Value::Int(n) => kv::Kind::Incr(k, by, Some(n)),
                            ref other => panic!("{other:?}"),
                        },
                        Err(Error::NotInteger | Error::Overflow) => kv::Kind::Incr(k, by, None),
                        Err(Error::Io | Error::Corrupt) => {
                            failed += 1;
                            kv::Kind::Failed
                        }
                        Err(e) => panic!("{e:?}"),
                    }
                } else if roll < 75 {
                    let tail = vec![b'0' + rng.below(10) as u8];
                    match run(Cmd::Append(&keys[k], &tail)) {
                        Err(Error::Io | Error::Corrupt) => {
                            failed += 1;
                            kv::Kind::Failed
                        }
                        r => match r.unwrap().value {
                            Value::Int(n) => kv::Kind::Append(k, tail, n as usize),
                            ref other => panic!("{other:?}"),
                        },
                    }
                } else if roll < 90 {
                    let names: [&[u8]; 2] = [&keys[k], &keys[j]];
                    match run(Cmd::MGet(&names)) {
                        Err(Error::Io | Error::Corrupt) => {
                            failed += 1;
                            kv::Kind::Failed
                        }
                        r => {
                            let Value::Multi(v) = r.unwrap().value.clone() else { unreachable!() };
                            kv::Kind::MGet(vec![(k, bytes_of(&v[0])), (j, bytes_of(&v[1]))])
                        }
                    }
                } else {
                    let other = rng.below(1000).to_string().into_bytes();
                    let pairs: [(&[u8], Bytes); 2] = [(&keys[k], num.clone().into()), (&keys[j], other.clone().into())];
                    run(Cmd::MSet(&pairs)).unwrap();
                    kv::Kind::MSet(vec![(k, num), (j, other)])
                };
                let ret = clock.fetch_add(1, SeqCst);
                log.push(kv::Op { kind, call, ret });
            }
            tx.send((log, failed)).unwrap();
        });
    }
        let mut ops = Vec::new();
    let mut failed = 0;
    for _ in 0..CLIENTS {
        match rx.recv_timeout(Duration::from_secs(60)) {
            Ok((log, f)) => {
                ops.extend(log);
                failed += f;
            }
            Err(_) => {
                stop.store(true, SeqCst);
                panic!("seed {seed}: clients made no progress for 60 s (deadlock?)");
            }
        }
    }
    stop.store(true, SeqCst);
    demoter.join().unwrap();
    assert!(kv::linearizable(vec![None; MIXED_KEYS], &ops), "seed {seed}: mixed history is not linearizable");
    let st = s.stats();
    assert_eq!(st.cold_in_handler, 0);
    if faults.read_eio_pct + faults.flip_pct == 0 {
        assert_eq!(st.corrupt, 0);
    }
    assert!(s.wait_idle(Duration::from_secs(10)));
    assert!(s.leaks().is_empty(), "{:?}", s.leaks());
    s.reap_retained();
    assert_eq!(s.reply_budget().used(), 0, "seed {seed}: a charge outlived every reply");
    assert_eq!(s.memory().resident, s.residency().hot_value_bytes);
    (st, failed)
}

#[test]
fn mixed_multi_key_histories_are_linearizable() {
    for b in backends() {
        for promote in [Promote::Never, Promote::Always] {
            let (mut fetched, mut installs) = (0, 0);
            for seed in 1..=seeds() {
                let (st, _) = mixed_history(b, tiered(promote), seed, Faults::default());
                fetched += st.fetches;
                installs += st.installs;
            }
            eprintln!("[mixed {b:?} {promote:?}] {} histories x {} ops linearizable; fetches {fetched}, installs {installs}", seeds(), CLIENTS as usize * MIXED_OPS);
        }
    }
}

/// The mixed histories on the disk tier with 5 % EIO and 2 % bit flips on
/// reads, on top of the short transfers and EINTR. Failed commands are
/// no-ops in the history, so a failed INCR or APPEND that had in fact been
/// applied shows up as a non-linearizable history.
#[test]
fn mixed_histories_with_read_faults_are_linearizable() {
    let faults = Faults {
        read_eio_pct: 5,
        flip_pct: 2,
        ..Faults::default()
    };
    for promote in [Promote::Never, Promote::Always] {
        let (mut failed, mut fetched) = (0, 0);
        for seed in 1..=seeds() {
            let (st, f) = mixed_history(Backend::Disk, tiered(promote), seed, faults);
            failed += f;
            fetched += st.fetches;
        }
        eprintln!("[mixed+read faults Disk {promote:?}] {} histories linearizable; fetches {fetched}, failed commands recorded as no-ops {failed}", seeds());
        assert!(failed > 0, "no read fault was injected");
    }
}

/// The mixed histories with every command running A, B or C at random on
/// one store, on both tiers, and with read faults on disk.
#[test]
fn mixed_architecture_histories_are_linearizable() {
    let mixed = |promote| Config {
        arch: Arch::Mixed,
        ..tiered(promote)
    };
    for b in backends() {
        for promote in [Promote::Never, Promote::Always] {
            let (mut fetched, mut installs, mut fallbacks) = (0, 0, 0);
            for seed in 1..=seeds() {
                let (st, _) = mixed_history(b, mixed(promote), seed, Faults::default());
                fetched += st.fetches;
                installs += st.installs;
                fallbacks += st.fallbacks;
            }
            eprintln!("[mixed-arch {b:?} {promote:?}] {} histories x {} ops linearizable; fetches {fetched}, installs {installs}, fallbacks {fallbacks}", seeds(), CLIENTS as usize * MIXED_OPS);
        }
    }
    let faults = Faults {
        read_eio_pct: 5,
        flip_pct: 2,
        ..Faults::default()
    };
    let mut failed = 0;
    for seed in 1..=seeds() {
        failed += mixed_history(Backend::Disk, mixed(Promote::Always), seed, faults).1;
    }
    eprintln!("[mixed-arch+read faults Disk] {} histories linearizable; failed commands recorded as no-ops {failed}", seeds());
    assert!(failed > 0, "no read fault was injected");
}
