//! Hot-path cost of pins and of the tiering machinery when nothing is cold,
//! against `PlainStore`, a RAM-only map with none of it. A plain timed
//! harness: fixed-duration runs, one warm-up, then REPS repetitions with the
//! mode order rotated each repetition.
//!
//!   BENCH_SECS=1 REPS=7 THREADS=1,4 cargo bench --offline --bench hotpath

use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use tierpoc::plain::PlainStore;
use tierpoc::*;

enum Target {
    Plain(PlainStore),
    Store(Store),
}

const KEYS: usize = 100_000;
const VALUE: usize = 128;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn key(i: usize) -> Vec<u8> {
    format!("key:{i:012}").into_bytes()
}

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Get,
    Set,
}

fn run(store: &Arc<Target>, keys: &Arc<Vec<Vec<u8>>>, op: Op, threads: usize, secs: f64) -> f64 {
    let barrier = Arc::new(Barrier::new(threads + 1));
    let dur = Duration::from_secs_f64(secs);
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let (store, keys, barrier) = (store.clone(), keys.clone(), barrier.clone());
            std::thread::spawn(move || {
                let value = [b'x'; VALUE];
                let c = Client::new(usize::MAX);
                let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ (t as u64 + 1);
                let mut ops = 0u64;
                barrier.wait();
                let start = Instant::now();
                loop {
                    for _ in 0..256 {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let k = &keys[(x % KEYS as u64) as usize];
                        // SET allocates a fresh value, as one read off the socket would be.
                        match (&*store, op) {
                            (Target::Plain(s), Op::Get) => {
                                black_box(s.get(k));
                            }
                            (Target::Plain(s), Op::Set) => {
                                black_box(s.set(k, &value[..]));
                            }
                            (Target::Store(s), Op::Get) => {
                                black_box(s.get(&c, k).unwrap());
                            }
                            (Target::Store(s), Op::Set) => {
                                black_box(s.set(&c, k, &value[..]).unwrap());
                            }
                        }
                    }
                    ops += 256;
                    if start.elapsed() >= dur {
                        return ops as f64 / start.elapsed().as_secs_f64();
                    }
                }
            })
        })
        .collect();
    barrier.wait();
    handles.into_iter().map(|h| h.join().unwrap()).sum()
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

fn main() {
    let secs: f64 = env("BENCH_SECS", 1.0);
    let reps: usize = env("REPS", 7);
    let threads: Vec<usize> = std::env::var("THREADS")
        .unwrap_or_else(|_| "1,4".into())
        .split(',')
        .map(|t| t.trim().parse().unwrap())
        .collect();
    let modes = [
        ("baseline", None),
        ("ram-nopin", Some(Mode::RamNoPin)),
        ("ram", Some(Mode::Ram)),
        ("tiered-mem", Some(Mode::Tiered)),
    ];

    let keys: Arc<Vec<Vec<u8>>> = Arc::new((0..KEYS).map(key).collect());
    let stores: Vec<Arc<Target>> = modes
        .iter()
        .map(|&(_, mode)| {
            let t = match mode {
                None => {
                    let s = PlainStore::new(Config::default().shards);
                    for k in keys.iter() {
                        s.set(k, &[b'x'; VALUE][..]);
                    }
                    Target::Plain(s)
                }
                Some(mode) => {
                    let s = Store::new(Config {
                        mode,
                        ..Config::default()
                    });
                    let c = Client::new(usize::MAX);
                    for k in keys.iter() {
                        s.set(&c, k, &[b'x'; VALUE][..]).unwrap();
                    }
                    Target::Store(s)
                }
            };
            Arc::new(t)
        })
        .collect();

    println!("# tierpoc hotpath: {KEYS} keys x {VALUE} B values, all resident, uniform keys");
    println!("# {secs} s per run, 1 warm-up + {reps} reps, mode order rotated per rep; Mops/s summed over threads");
    println!("op   threads mode        median   min      max      spread  vs baseline");
    for op in [Op::Get, Op::Set] {
        for &t in &threads {
            for s in &stores {
                run(s, &keys, op, t, secs / 2.0);
            }
            let mut results: Vec<Vec<f64>> = vec![Vec::new(); modes.len()];
            for rep in 0..reps {
                for j in 0..modes.len() {
                    let m = (j + rep) % modes.len();
                    results[m].push(run(&stores[m], &keys, op, t, secs) / 1e6);
                }
            }
            let base = median(&mut results[0].clone());
            for (m, r) in results.iter_mut().enumerate() {
                let med = median(r);
                let (lo, hi) = (r[0], r[r.len() - 1]);
                println!(
                    "{:<4} {:<7} {:<11} {:>7.3}  {:>7.3}  {:>7.3}  {:>5.1}%  {:>+6.1}%",
                    if op == Op::Get { "GET" } else { "SET" },
                    t,
                    modes[m].0,
                    med,
                    lo,
                    hi,
                    (hi - lo) / med * 100.0,
                    (med / base - 1.0) * 100.0
                );
            }
        }
    }
}
