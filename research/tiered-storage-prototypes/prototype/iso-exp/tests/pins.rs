//! Pin-stripe collisions and demotion starvation. These print measurements
//! (see BASELINE-CORRECTIONS.md) and assert only that they agree with the
//! birthday math and that an unrelated stripe is never blocked.
#![cfg(not(loom))]

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use tierpoc::*;

const STRIPES: u64 = 4096;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn stripe(key: &[u8]) -> u64 {
    hash_key(key) & (STRIPES - 1)
}

#[test]
fn stripe_collisions_match_the_birthday_math() {
    let mut rng = Rng(0x1234_5678_9abc_def1);
    let trials = 20_000;
    eprintln!("[stripes] pins in flight | P(two share a stripe) theory / measured | P(candidate blocked) theory / measured");
    for n in [4u64, 16, 64, 128, 256, 1024] {
        let p_pair = 1.0 - (0..n).map(|i| 1.0 - i as f64 / STRIPES as f64).product::<f64>();
        let p_block = 1.0 - (1.0 - 1.0 / STRIPES as f64).powi(n as i32);
        let (mut pair, mut block) = (0, 0);
        let mut seen = vec![false; STRIPES as usize];
        for _ in 0..trials {
            seen.iter_mut().for_each(|s| *s = false);
            let mut collided = false;
            for _ in 0..n {
                let st = stripe(format!("key:{}", rng.next()).as_bytes()) as usize;
                collided |= seen[st];
                seen[st] = true;
            }
            pair += collided as u32;
            block += seen[stripe(format!("cand:{}", rng.next()).as_bytes()) as usize] as u32;
        }
        let (mp, mb) = (pair as f64 / trials as f64, block as f64 / trials as f64);
        eprintln!("[stripes] {n:>5} | {p_pair:.4} / {mp:.4} | {p_block:.5} / {mb:.5}");
        assert!((mp - p_pair).abs() < 0.02, "pair collisions {mp} vs {p_pair}");
        assert!((mb - p_block).abs() < 0.01, "blocking {mb} vs {p_block}");
    }

    let keys = 1_000_000u64;
    let mut per = vec![0u32; STRIPES as usize];
    for i in 0..keys {
        per[stripe(format!("key:{i:012}").as_bytes()) as usize] += 1;
    }
    let (min, max) = (per.iter().min().unwrap(), per.iter().max().unwrap());
    let mean = keys as f64 / STRIPES as f64;
    eprintln!("[stripes] {keys} sequential keys over {STRIPES} stripes: mean {mean:.1}, min {min}, max {max} keys per stripe");
    assert!((*max as f64) < mean * 1.5 && (*min as f64) > mean * 0.5);
}

#[test]
fn a_hot_key_starves_demotion_of_its_stripe_mates() {
    let results = demote_while_reading(Config::default());
    assert_eq!(results[2].2, 0, "a key on another stripe is never blocked");
}

/// In a mixed store, A-style readers block demotion of every key on their
/// stripe, including keys only C-style commands touch.
#[test]
fn a_readers_in_a_mixed_store_block_their_stripe_mates() {
    let mut table = [Arch::C; 7];
    table[0] = Arch::A;
    let results = demote_while_reading(Config {
        arch: Arch::Mixed,
        mixed: table,
        ..Config::default()
    });
    assert!(results[1].2 > 0, "expected the C-only stripe mate to be blocked: {results:?}");
    assert_eq!(results[2].2, 0, "a key on another stripe is never blocked");
}

/// B and C take no pin for GET, so readers never block a demotion.
#[test]
fn cold_aware_reads_never_block_demotion() {
    for arch in [Arch::B, Arch::C] {
        let results = demote_while_reading(Config { arch, ..Config::default() });
        assert!(results.iter().all(|r| r.2 == 0), "{arch:?}: {results:?}");
    }
}

/// Two threads GET `hot` while the test demotes `hot`, a key on the same
/// pin stripe and a key on another stripe. Returns (key, done, pinned).
fn demote_while_reading(cfg: Config) -> Vec<(String, u32, u32)> {
    let arch = cfg.arch;
    let s = Store::new(cfg);
    let c = Client::new(usize::MAX);
    let hot = b"hot".to_vec();
    let mate = (0..).map(|i| format!("mate{i}").into_bytes()).find(|k| stripe(k) == stripe(&hot)).unwrap();
    let other = (0..).map(|i| format!("other{i}").into_bytes()).find(|k| stripe(k) != stripe(&hot)).unwrap();
    for k in [&hot, &mate, &other] {
        s.set(&c, k, &b"v"[..]).unwrap();
    }
    let stop = AtomicBool::new(false);
    let attempts = 20_000;
    let results = std::thread::scope(|t| {
        for _ in 0..2 {
            t.spawn(|| {
                let c = Client::new(usize::MAX);
                while !stop.load(SeqCst) {
                    s.get(&c, &hot).unwrap();
                }
            });
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        let mut out = Vec::new();
        for k in [&hot, &mate, &other] {
            let (mut done, mut pinned) = (0u32, 0u32);
            for _ in 0..attempts {
                match s.demote(k) {
                    Demote::Done => {
                        done += 1;
                        s.set(&c, k, &b"v"[..]).unwrap();
                    }
                    Demote::Pinned => pinned += 1,
                    other => panic!("{other:?}"),
                }
            }
            out.push((String::from_utf8_lossy(k).into_owned(), done, pinned));
        }
        stop.store(true, SeqCst);
        out
    });
    for (k, done, pinned) in &results {
        eprintln!(
            "[starvation {arch:?}] {k:>8}: {done} demoted, {pinned} pinned of {attempts} attempts ({:.1} % blocked)",
            *pinned as f64 * 100.0 / attempts as f64
        );
    }
    assert!(s.leaks().is_empty(), "{:?}", s.leaks());
    results
}
