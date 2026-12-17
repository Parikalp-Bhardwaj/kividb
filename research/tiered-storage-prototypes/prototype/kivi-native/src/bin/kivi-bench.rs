//! Size report and hot/cold throughput for kivi-native. See README.md.
//!
//!   kivi-bench sizes --keys 100000 --value-size 128 --dataset cold80 --ttl 1
//!   kivi-bench bench --dataset hot --op get --threads 1 --value-size 128 --dist zipf \
//!       --keys 100000 --warmup 0.5 --duration 2 --seed 1 --label x
//!   kivi-bench summarize runs.jsonl

use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use kivi_native::{Config, Store, count, slab};

#[global_allocator]
static GLOBAL: count::Counting = count::Counting;

const FAR: u64 = 4_000_000_000_000;

fn config_name() -> &'static str {
    if cfg!(feature = "tier") {
        "native-tiered"
    } else {
        "native-ram"
    }
}

#[cfg(target_os = "macos")]
type Usec = i32;
#[cfg(not(target_os = "macos"))]
type Usec = i64;

#[repr(C)]
#[derive(Clone, Copy)]
struct Timeval {
    sec: i64,
    usec: Usec,
}

#[repr(C)]
struct Rusage {
    utime: Timeval,
    stime: Timeval,
    rest: [i64; 14],
}

unsafe extern "C" {
    fn getrusage(who: i32, usage: *mut Rusage) -> i32;
}

fn cpu_ns() -> u64 {
    let t0 = Timeval { sec: 0, usec: 0 };
    let mut r = Rusage {
        utime: t0,
        stime: t0,
        rest: [0; 14],
    };
    // SAFETY: `r` is a valid rusage buffer.
    assert_eq!(unsafe { getrusage(0, &mut r) }, 0);
    let ns = |t: Timeval| t.sec as u64 * 1_000_000_000 + t.usec as u64 * 1000;
    ns(r.utime) + ns(r.stime)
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
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

struct Args(BTreeMap<String, String>);

impl Args {
    fn parse(rest: &[String]) -> Args {
        let mut m = BTreeMap::new();
        for pair in rest.chunks(2) {
            let k = pair[0].strip_prefix("--").expect("--name value");
            m.insert(k.to_string(), pair.get(1).cloned().unwrap_or_default());
        }
        Args(m)
    }
    fn get(&self, k: &str, default: &str) -> String {
        self.0
            .get(k)
            .cloned()
            .unwrap_or_else(|| default.to_string())
    }
    fn num<T: std::str::FromStr>(&self, k: &str, default: &str) -> T {
        self.get(k, default)
            .parse()
            .ok()
            .unwrap_or_else(|| panic!("--{k}"))
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("key:{i:012}").into_bytes()
}

fn cold_pct(dataset: &str) -> usize {
    match dataset {
        "hot" => 0,
        "cold80" => 80,
        "cold100" => 100,
        d => panic!("dataset {d}"),
    }
}

fn fill(s: &Store, keys: &[Vec<u8>], size: usize, dataset: &str, ttl: bool) {
    let v = vec![b'x'; size];
    for k in keys {
        if ttl {
            s.set_ex(k, &v, FAR);
        } else {
            s.set(k, &v);
        }
    }
    let cold = cold_pct(dataset);
    assert!(
        cold == 0 || cfg!(feature = "tier"),
        "cold datasets need the tier feature"
    );
    for (i, k) in keys.iter().enumerate() {
        if i % 100 < cold {
            assert_eq!(s.demote(k), kivi_native::Demote::Done);
        }
    }
}

fn sizes(a: &Args) {
    let n: usize = a.num("keys", "100000");
    let size: usize = a.num("value-size", "128");
    let dataset = a.get("dataset", "hot");
    let ttl = a.get("ttl", "0") == "1";
    let keys: Vec<Vec<u8>> = (0..n).map(key).collect();
    count::enable(true);
    let before = count::live();
    let s = Store::new(Config::default());
    fill(&s, &keys, size, &dataset, ttl);
    let after = count::live();
    count::enable(false);
    let (table, blocks, ttl_list, extents) = s.bytes_by_part();
    let (slabs, handed) = slab::stats();
    let usable = (after.1 - before.1) as usize;
    let requested = (after.0 - before.0) as usize;
    let per = |b: usize| b as f64 / n as f64;
    let cold = (0..n).filter(|i| i % 100 < cold_pct(&dataset)).count();
    let other = usable as isize - (table + slabs + ttl_list + extents) as isize;
    println!(
        "{{\"config\":\"{}\",\"keys\":{n},\"value_size\":{size},\"dataset\":\"{dataset}\",\"ttl\":{ttl},\"cold_keys\":{cold},\
\"usable_per_key\":{:.1},\"requested_per_key\":{:.1},\"table_per_key\":{:.1},\"blocks_per_key\":{:.1},\
\"slab_per_key\":{:.1},\"slab_header_per_key\":{:.2},\"slab_unused_per_key\":{:.1},\"ttl_list_per_key\":{:.1},\
\"extent_table_per_key\":{:.1},\"other_per_key\":{:.1},\"compacted_per_key\":{:.1},\"shards\":{},\"disk_bytes\":{}}}",
        config_name(),
        per(usable),
        per(requested),
        per(table),
        per(blocks),
        per(slabs),
        per(slabs) / 255.0,
        per(slabs - handed),
        per(ttl_list),
        per(extents),
        other as f64 / n as f64,
        (table + blocks + ttl_list + extents) as f64 / n as f64 + other as f64 / n as f64,
        s.config().shards,
        s.tier().disk_bytes().0,
    );
    assert_eq!(blocks, handed, "every handed-out block is an entry");
}

/// Key indices in access order: uniform, or zipf(0.99) ranks scattered over the keys.
fn sequence(n: usize, dist: &str, len: usize, seed: u64) -> Vec<u32> {
    let mut rng = Rng::new(seed);
    match dist {
        "uniform" => (0..len).map(|_| (rng.next() % n as u64) as u32).collect(),
        "zipf" => {
            let mut cdf = Vec::with_capacity(n);
            let mut sum = 0.0;
            for r in 1..=n {
                sum += 1.0 / (r as f64).powf(0.99);
                cdf.push(sum);
            }
            (0..len)
                .map(|_| {
                    let u = rng.unit() * sum;
                    let rank = cdf.partition_point(|&c| c < u).min(n - 1);
                    ((rank as u64 * 2_654_435_761) % n as u64) as u32
                })
                .collect()
        }
        d => panic!("dist {d}"),
    }
}

fn bench(a: &Args) {
    let n: usize = a.num("keys", "100000");
    let size: usize = a.num("value-size", "128");
    let threads: usize = a.num("threads", "1");
    let dataset = a.get("dataset", "hot");
    let op = a.get("op", "get");
    let dist = a.get("dist", "uniform");
    let warmup: f64 = a.num("warmup", "0.5");
    let duration: f64 = a.num("duration", "2");
    let seed: u64 = a.num("seed", "1");
    let label = a.get("label", "");
    let keys: Vec<Vec<u8>> = (0..n).map(key).collect();
    let s = Store::new(Config::default());
    fill(&s, &keys, size, &dataset, false);
    let seqs: Vec<Vec<u32>> = (0..threads)
        .map(|t| sequence(n, &dist, 1 << 20, seed ^ (t as u64 + 1) * 7919))
        .collect();
    let stop = AtomicBool::new(false);
    let measuring = AtomicBool::new(false);
    let start = Barrier::new(threads + 1);
    let begun = Barrier::new(threads + 1);
    let write_every = if op == "mix" { 10 } else { usize::MAX };
    let mut counts = Vec::new();
    let mut cpu = 0;
    let mut secs = 0.0;
    std::thread::scope(|scope| {
        let handles: Vec<_> = seqs
            .iter()
            .map(|seq| {
                let (s, keys, stop, measuring, start, begun) =
                    (&s, &keys, &stop, &measuring, &start, &begun);
                scope.spawn(move || {
                    let value = vec![b'y'; size];
                    let mut out = Vec::with_capacity(size);
                    let (mut i, mut ops) = (0usize, 0u64);
                    start.wait();
                    let mut counting = false;
                    loop {
                        for _ in 0..256 {
                            let k = &keys[seq[i & ((1 << 20) - 1)] as usize];
                            if i % write_every == write_every - 1 {
                                s.set(k, &value);
                            } else {
                                black_box(s.get_into(k, &mut out).unwrap());
                            }
                            i += 1;
                        }
                        if counting {
                            ops += 256;
                        }
                        if !counting && measuring.load(Relaxed) {
                            counting = true;
                            begun.wait();
                        }
                        if stop.load(Relaxed) {
                            break ops;
                        }
                    }
                })
            })
            .collect();
        start.wait();
        std::thread::sleep(Duration::from_secs_f64(warmup));
        measuring.store(true, Relaxed);
        begun.wait();
        let (t0, c0) = (Instant::now(), cpu_ns());
        std::thread::sleep(Duration::from_secs_f64(duration));
        stop.store(true, Relaxed);
        secs = t0.elapsed().as_secs_f64();
        cpu = cpu_ns() - c0;
        counts = handles.into_iter().map(|h| h.join().unwrap()).collect();
    });
    let ops: u64 = counts.iter().sum();
    println!(
        "{{\"label\":\"{label}\",\"config\":\"{}\",\"dataset\":\"{dataset}\",\"op\":\"{op}\",\"threads\":{threads},\
\"value_size\":{size},\"dist\":\"{dist}\",\"keys\":{n},\"seed\":{seed},\"ops\":{ops},\"secs\":{secs:.4},\
\"mops\":{:.3},\"cpu_ns_per_op\":{:.1},\"tier_reads\":{}}}",
        config_name(),
        ops as f64 / secs / 1e6,
        cpu as f64 / ops as f64,
        s.tier().reads(),
    );
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let at = line
        .find(&format!("\"{name}\":"))
        .unwrap_or_else(|| panic!("{name} in {line}"))
        + name.len()
        + 3;
    let rest = &line[at..];
    let end = rest.find([',', '}']).unwrap();
    rest[..end].trim_matches('"')
}

fn summarize(path: &str) {
    let text = std::fs::read_to_string(path).unwrap();
    let mut cells: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for line in text.lines().filter(|l| l.starts_with('{')) {
        let cell = ["config", "dataset", "op", "threads", "value_size", "dist"]
            .map(|f| field(line, f))
            .join(" ");
        cells
            .entry(cell)
            .or_default()
            .push(field(line, "mops").parse().unwrap());
    }
    println!("config dataset op threads value_size dist | reps median min max (Mops/s)");
    for (cell, mut v) in cells {
        v.sort_by(f64::total_cmp);
        println!(
            "{cell} | {} {:.2} {:.2} {:.2}",
            v.len(),
            v[v.len() / 2],
            v[0],
            v[v.len() - 1]
        );
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let a = || Args::parse(&args[2..]);
    match args.get(1).map(String::as_str) {
        Some("sizes") => sizes(&a()),
        Some("bench") => bench(&a()),
        Some("summarize") => summarize(&args[2]),
        _ => eprintln!("kivi-bench sizes|bench|summarize, see README.md"),
    }
}
