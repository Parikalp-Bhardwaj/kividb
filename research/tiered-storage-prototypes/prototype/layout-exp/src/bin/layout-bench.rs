//! Entry-layout bench. See README.md.
//!
//!   layout-bench types
//!   layout-bench sizes --keys 100000 --value-size 128,1024
//!   layout-bench bench --layouts all --threads 1,4 --value-size 128,1024 \
//!     --dist uniform,zipf --op get,set --dataset hot,cold80,clean \
//!     --warmup 0.5 --duration 2 --reps 5 --out runs.jsonl
//!   layout-bench summarize runs.jsonl

use std::collections::BTreeMap;
use std::hint::black_box;
use std::io::Write;
use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use layout_exp::layouts::{a, amin, bmap, bslab, cenum, dbox, dsplit, Meta};
use layout_exp::{count, with_layout, Bytes, Layout, Store, NAMES};

#[global_allocator]
static GLOBAL: count::Counting = count::Counting;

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

extern "C" {
    fn getrusage(who: i32, usage: *mut Rusage) -> i32;
}

/// User + system CPU time of the whole process, in nanoseconds.
fn cpu_ns() -> u64 {
    let t0 = Timeval { sec: 0, usec: 0 };
    let mut r = Rusage { utime: t0, stime: t0, rest: [0; 14] };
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
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            v.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Dataset {
    /// Every key hot, never demoted.
    Hot,
    /// 4 keys in 5 demoted; operations go to the hot fifth.
    Cold80,
    /// Every key demoted (size report only).
    Cold100,
    /// Every key demoted, then promoted keeping a clean copy (GET only).
    Clean,
}

impl Dataset {
    fn parse(s: &str) -> Dataset {
        match s {
            "hot" => Dataset::Hot,
            "cold80" => Dataset::Cold80,
            "cold100" => Dataset::Cold100,
            "clean" => Dataset::Clean,
            _ => panic!("dataset is hot, cold80, cold100 or clean"),
        }
    }
    fn name(self) -> &'static str {
        match self {
            Dataset::Hot => "hot",
            Dataset::Cold80 => "cold80",
            Dataset::Cold100 => "cold100",
            Dataset::Clean => "clean",
        }
    }
    fn cold(self, i: usize) -> bool {
        match self {
            Dataset::Hot => false,
            Dataset::Cold80 => i % 5 != 0,
            Dataset::Cold100 | Dataset::Clean => true,
        }
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("key:{i:012}").into_bytes()
}

/// Fills a store and puts it in the dataset's state. Tick 1 for promotions.
fn fill<L: Layout>(s: &Store<L>, keys: &[Vec<u8>], size: usize, d: Dataset) {
    let v = vec![b'x'; size];
    for k in keys {
        s.set(k, Bytes::from(&v[..]));
    }
    if !L::TIERED {
        return;
    }
    for (i, k) in keys.iter().enumerate() {
        if d.cold(i) {
            assert!(s.demote(k, 0, 0));
        }
    }
    if d == Dataset::Clean {
        for k in keys {
            s.get_promote(k, true, 1).unwrap();
        }
    }
}

struct Opts {
    layouts: Vec<String>,
    threads: Vec<usize>,
    sizes: Vec<usize>,
    dists: Vec<f64>,
    ops: Vec<String>,
    datasets: Vec<Dataset>,
    keys: Vec<usize>,
    warmup: f64,
    duration: f64,
    reps: usize,
    seed: u64,
    label: String,
    out: Option<String>,
}

fn list<T>(s: &str, f: impl Fn(&str) -> T) -> Vec<T> {
    s.split(',').map(|x| f(x.trim())).collect()
}

fn parse(args: &[String]) -> Opts {
    let mut o = Opts {
        layouts: NAMES.iter().map(|s| s.to_string()).collect(),
        threads: vec![1, 4],
        sizes: vec![128, 1024],
        dists: vec![0.0, 0.99],
        ops: vec!["get".into(), "set".into()],
        datasets: vec![Dataset::Hot, Dataset::Cold80, Dataset::Clean],
        keys: vec![100_000],
        warmup: 0.5,
        duration: 2.0,
        reps: 5,
        seed: 1,
        label: "results".into(),
        out: None,
    };
    let mut i = 0;
    while i < args.len() {
        let v = args.get(i + 1).cloned().unwrap_or_default();
        match args[i].as_str() {
            "--layouts" if v == "all" => {}
            "--layouts" => o.layouts = list(&v, |x| x.to_string()),
            "--threads" => o.threads = list(&v, |x| x.parse().unwrap()),
            "--value-size" => o.sizes = list(&v, |x| x.parse().unwrap()),
            "--dist" => {
                o.dists = list(&v, |x| match x {
                    "uniform" => 0.0,
                    "zipf" => 0.99,
                    z => z.strip_prefix("zipf:").expect("uniform, zipf or zipf:THETA").parse().unwrap(),
                })
            }
            "--op" => o.ops = list(&v, |x| x.to_string()),
            "--dataset" => o.datasets = list(&v, Dataset::parse),
            "--keys" => o.keys = list(&v, |x| x.parse().unwrap()),
            "--warmup" => o.warmup = v.parse().unwrap(),
            "--duration" => o.duration = v.parse().unwrap(),
            "--reps" => o.reps = v.parse().unwrap(),
            "--seed" => o.seed = v.parse().unwrap(),
            "--label" => o.label = v,
            "--out" => o.out = Some(v),
            other => panic!("unknown option {other}"),
        }
        i += 2;
    }
    for l in &o.layouts {
        assert!(NAMES.contains(&l.as_str()), "unknown layout {l}; one of {NAMES:?}");
    }
    assert!(o.ops.iter().all(|x| x == "get" || x == "set"));
    o
}

fn output(o: &Opts) -> Box<dyn Write> {
    match &o.out {
        Some(p) => Box::new(std::fs::OpenOptions::new().create(true).append(true).open(p).unwrap()),
        None => Box::new(std::io::stdout()),
    }
}

fn types() {
    fn row<T>(name: &str) {
        println!("{{\"mode\":\"types\",\"type\":\"{name}\",\"size\":{},\"align\":{}}}", size_of::<T>(), align_of::<T>());
    }
    row::<Bytes>("Arc<[u8]> (value handle)");
    row::<Option<Bytes>>("Option<Arc<[u8]>>");
    row::<Box<[u8]>>("Box<[u8]> (key)");
    row::<a::Val>("a::Val");
    row::<a::Entry>("a::Entry");
    row::<(Box<[u8]>, a::Entry)>("a slot (key, Entry)");
    row::<amin::Entry>("amin::Entry");
    row::<(Box<[u8]>, amin::Entry)>("a-min slot");
    row::<bslab::BVal>("bslab::BVal");
    row::<(Box<[u8]>, bslab::BVal)>("b-slab slot");
    row::<Meta>("Meta (b-slab slab element, d-box box)");
    row::<(Box<[u8]>, Bytes)>("b-map hot slot / plain slot");
    row::<bmap::Side>("bmap::Side");
    row::<(Box<[u8]>, bmap::Side)>("b-map side slot");
    row::<cenum::CVal>("cenum::CVal");
    row::<(Box<[u8]>, cenum::CVal)>("c-enum slot");
    row::<dbox::DVal>("dbox::DVal");
    row::<(Box<[u8]>, dbox::DVal)>("d-box slot");
    row::<dsplit::DVal>("dsplit::DVal (Option<Arc>, Option<Box<Side>>)");
    row::<(Box<[u8]>, dsplit::DVal)>("d-split slot");
}

/// What one value's `Arc<[u8]>` takes: requested and usable bytes.
fn value_cost(size: usize) -> (i64, i64) {
    let v = vec![b'x'; size];
    count::enable(true);
    let (r0, u0) = count::live();
    let b = Bytes::from(&v[..]);
    let (r1, u1) = count::live();
    drop(b);
    count::enable(false);
    (r1 - r0, u1 - u0)
}

fn sizes(o: &Opts) {
    let mut out = output(o);
    for &n in &o.keys {
        let keys: Vec<Vec<u8>> = (0..n).map(key).collect();
        for &size in &o.sizes {
            let (_, vuse) = value_cost(size);
            for d in [Dataset::Hot, Dataset::Cold80, Dataset::Cold100, Dataset::Clean] {
                for name in &o.layouts {
                    if name == "plain" && d != Dataset::Hot {
                        continue;
                    }
                    let line = with_layout!(name.as_str(), S => {
                        count::enable(true);
                        let (r0, u0) = count::live();
                        let s = S::default();
                        fill(&s, &keys, size, d);
                        let (r1, u1) = count::live();
                        count::enable(false);
                        let f = s.footprint();
                        assert_eq!(f.len, n);
                        let hot = (0..n).filter(|i| !d.cold(*i) || d == Dataset::Clean).count() as i64;
                        let per = |x: i64| x as f64 / n as f64;
                        let (req, usable) = (r1 - r0, u1 - u0);
                        let line = format!(
                            concat!(
                                "{{\"mode\":\"sizes\",\"layout\":\"{}\",\"keys\":{},\"value_size\":{},\"dataset\":\"{}\",",
                                "\"slot_bytes\":{},\"side_slot_bytes\":{},\"len\":{},\"capacity\":{},\"table_bytes_est\":{},",
                                "\"side_len\":{},\"side_capacity\":{},\"side_bytes_est\":{},\"hot_values\":{},",
                                "\"value_usable\":{},\"requested\":{},\"usable\":{},\"per_key_requested\":{:.1},",
                                "\"per_key_usable\":{:.1},\"per_key_usable_minus_values\":{:.1},",
                                "\"per_key_table_est\":{:.1},\"per_key_side_est\":{:.1},\"tier_extents\":{}}}"
                            ),
                            name, n, size, d.name(), f.slot_bytes, f.side_slot_bytes, f.len, f.capacity,
                            f.table_bytes, f.side_len, f.side_capacity, f.side_bytes, hot, vuse, req, usable,
                            per(req), per(usable), per(usable - hot * vuse), per(f.table_bytes as i64),
                            per(f.side_bytes as i64), s.tier.live().0,
                        );
                        line
                    });
                    writeln!(out, "{line}").unwrap();
                }
            }
        }
    }
}

fn zipf_cdf(n: usize, theta: f64) -> Vec<f64> {
    let mut acc = 0.0;
    let mut cdf: Vec<f64> = (0..n)
        .map(|r| {
            acc += 1.0 / ((r + 1) as f64).powf(theta);
            acc
        })
        .collect();
    for c in cdf.iter_mut() {
        *c /= acc;
    }
    cdf
}

/// One thread's key indices, generated before timing and the same for
/// every layout. Zipf ranks are scattered over the targets by `perm`.
fn stream(seed: u64, thread: usize, targets: &[u32], theta: f64, cdf: &[f64]) -> Vec<u32> {
    let mut rng = Rng::new(seed * 1_000_003 + thread as u64);
    (0..1 << 20)
        .map(|_| {
            let r = if theta == 0.0 {
                rng.below(targets.len() as u64) as usize
            } else {
                let u = rng.unit();
                cdf.partition_point(|&c| c < u).min(targets.len() - 1)
            };
            targets[r]
        })
        .collect()
}

fn timed<L: Layout>(s: &Arc<Store<L>>, keys: &Arc<Vec<Vec<u8>>>, streams: &[Arc<Vec<u32>>], set: bool, size: usize, secs: f64) -> (u64, f64, u64) {
    let barrier = Arc::new(Barrier::new(streams.len() + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let total = Arc::new(AtomicU64::new(0));
    let handles: Vec<_> = streams
        .iter()
        .map(|st| {
            let (s, keys, st, barrier, stop, total) = (s.clone(), keys.clone(), st.clone(), barrier.clone(), stop.clone(), total.clone());
            std::thread::spawn(move || {
                let value = vec![b'x'; size];
                let mask = st.len() - 1;
                let mut i = 0usize;
                barrier.wait();
                while !stop.load(Relaxed) {
                    for _ in 0..64 {
                        let k = &keys[st[i & mask] as usize];
                        if set {
                            s.set(k, Bytes::from(&value[..]));
                        } else {
                            black_box(s.get(k));
                        }
                        i += 1;
                    }
                }
                total.fetch_add(i as u64, Relaxed);
            })
        })
        .collect();
    barrier.wait();
    let (t0, c0) = (Instant::now(), cpu_ns());
    std::thread::sleep(Duration::from_secs_f64(secs));
    stop.store(true, Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    (total.load(Relaxed), t0.elapsed().as_secs_f64(), cpu_ns() - c0)
}

#[derive(Clone)]
struct Cell {
    dataset: Dataset,
    op: String,
    threads: usize,
    size: usize,
    theta: f64,
    keys: usize,
}

fn dist_name(theta: f64) -> String {
    if theta == 0.0 {
        "uniform".into()
    } else {
        format!("zipf{theta}")
    }
}

fn bench(o: &Opts) {
    let mut out = output(o);
    let mut cells = Vec::new();
    for &keys in &o.keys {
        for &dataset in &o.datasets {
            for op in &o.ops {
                if dataset == Dataset::Clean && op == "set" || dataset == Dataset::Cold100 {
                    continue;
                }
                for &threads in &o.threads {
                    for &size in &o.sizes {
                        for &theta in &o.dists {
                            cells.push(Cell { dataset, op: op.clone(), threads, size, theta, keys });
                        }
                    }
                }
            }
        }
    }
    let runs = cells.len() * o.layouts.len() * o.reps;
    eprintln!(
        "# {} cells x {} layouts x {} reps = {runs} runs, about {:.0} min plus prefill",
        cells.len(),
        o.layouts.len(),
        o.reps,
        runs as f64 * (o.warmup + o.duration + 0.1) / 60.0
    );
    let mut streams: BTreeMap<(usize, Dataset, u64, usize), Arc<Vec<u32>>> = BTreeMap::new();
    let mut keysets: BTreeMap<usize, Arc<Vec<Vec<u8>>>> = BTreeMap::new();
    let mut order_rng = Rng::new(o.seed ^ 0x0de5);
    for rep in 0..o.reps {
        let mut order: Vec<(Cell, String)> = cells.iter().flat_map(|c| o.layouts.iter().map(move |l| (c.clone(), l.clone()))).collect();
        order_rng.shuffle(&mut order);
        for (pos, (c, layout)) in order.iter().enumerate() {
            let keys = keysets.entry(c.keys).or_insert_with(|| Arc::new((0..c.keys).map(key).collect())).clone();
            let st: Vec<Arc<Vec<u32>>> = (0..c.threads)
                .map(|t| {
                    let id = (c.keys, c.dataset, c.theta.to_bits(), t);
                    streams
                        .entry(id)
                        .or_insert_with(|| {
                            let mut targets: Vec<u32> = (0..c.keys as u32).filter(|i| !c.dataset.cold(*i as usize) || c.dataset == Dataset::Clean).collect();
                            Rng::new(o.seed ^ 0x5eed).shuffle(&mut targets);
                            let cdf = if c.theta == 0.0 { Vec::new() } else { zipf_cdf(targets.len(), c.theta) };
                            Arc::new(stream(o.seed, t, &targets, c.theta, &cdf))
                        })
                        .clone()
                })
                .collect();
            let set = c.op == "set";
            let (ops, secs, cpu) = with_layout!(layout.as_str(), S => {
                let s = Arc::new(S::default());
                fill(&s, &keys, c.size, c.dataset);
                if o.warmup > 0.0 {
                    timed(&s, &keys, &st, set, c.size, o.warmup);
                }
                timed(&s, &keys, &st, set, c.size, o.duration)
            });
            let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
            writeln!(
                out,
                concat!(
                    "{{\"mode\":\"run\",\"label\":\"{}\",\"layout\":\"{}\",\"dataset\":\"{}\",\"op\":\"{}\",\"threads\":{},",
                    "\"value_size\":{},\"dist\":\"{}\",\"keys\":{},\"rep\":{},\"pos\":{},\"ops\":{},\"secs\":{:.4},",
                    "\"mops\":{:.3},\"cpu_ns_per_op\":{:.1},\"ts\":{}}}"
                ),
                o.label, layout, c.dataset.name(), c.op, c.threads, c.size, dist_name(c.theta), c.keys, rep, pos, ops, secs,
                ops as f64 / secs / 1e6, cpu as f64 / ops as f64, ts
            )
            .unwrap();
            out.flush().unwrap();
        }
    }
}

fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let at = line.find(&format!("\"{name}\":"))? + name.len() + 3;
    let rest = &line[at..];
    let end = rest.find([',', '}']).unwrap_or(rest.len());
    Some(rest[..end].trim_matches('"'))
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

fn summarize(path: &str) {
    let text = std::fs::read_to_string(path).unwrap();
    let mut cells: BTreeMap<String, BTreeMap<String, Vec<f64>>> = BTreeMap::new();
    for line in text.lines().filter(|l| field(l, "mode") == Some("run")) {
        let f = |n| field(line, n).unwrap_or("?");
        let cell = format!("{} {} t{} {}B {} keys={}", f("dataset"), f("op"), f("threads"), f("value_size"), f("dist"), f("keys"));
        let mops: f64 = f("mops").parse().unwrap();
        cells.entry(cell).or_default().entry(f("layout").to_string()).or_default().push(mops);
    }
    println!("Median Mops/s per cell (n, then [min-max]); % is the median relative to plain.");
    for (cell, by) in &mut cells {
        println!("\n{cell}");
        let base = by.get_mut("plain").map(|v| median(&mut v.clone()));
        for name in NAMES {
            let Some(v) = by.get_mut(name) else { continue };
            let n = v.len();
            let m = median(v);
            let rel = base.map_or(String::new(), |b| format!("{:+.1}%", (m / b - 1.0) * 100.0));
            println!("  {name:<7} {m:>8.2}  n={n} [{:.2}-{:.2}] {rel}", v[0], v[n - 1]);
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("types") => types(),
        Some("sizes") => sizes(&parse(&args[1..])),
        Some("bench") => bench(&parse(&args[1..])),
        Some("summarize") => summarize(args.get(1).expect("summarize FILE")),
        _ => eprintln!("usage: layout-bench types | sizes [opts] | bench [opts] | summarize FILE"),
    }
}
