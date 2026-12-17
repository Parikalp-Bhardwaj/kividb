//! Hot-path ablation bench. Every value is resident; nothing is demoted.
//! Prints one JSON line per measured run. See README.md and
//! HOT-PATH-OVERHEAD-ANALYSIS.md for the method.
//!
//!   tierpoc-hotbench --configs ladder,stores --threads 1,4 --value-size 128 \
//!     --dist uniform,zipf --mix 100,90,50 --warmup 0.3 --duration 1 --reps 5
//!   tierpoc-hotbench --summarize logs/hotbench/run.jsonl

// The ablation module does not exist in the Loom build.
#[cfg(loom)]
fn main() {}

#[cfg(not(loom))]
fn main() {
    imp::main()
}

#[cfg(not(loom))]
mod imp {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use tierpoc::ablation::{self, Target};
    use tierpoc::Client;

    /// Counts allocations only while `COUNTING` is set, and only on the thread
    /// that allocates, so timed runs pay one relaxed load per allocation.
    struct Counting;

    static COUNTING: AtomicBool = AtomicBool::new(false);

    thread_local! {
        static ALLOCS: Cell<u64> = const { Cell::new(0) };
    }

    fn note_alloc() {
        if COUNTING.load(Relaxed) {
            let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        }
    }

    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            note_alloc();
            unsafe { System.alloc(l) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            note_alloc();
            unsafe { System.realloc(p, l, n) }
        }
    }

    #[global_allocator]
    static GLOBAL: Counting = Counting;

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
        let mut r = Rusage {
            utime: Timeval { sec: 0, usec: 0 },
            stime: Timeval { sec: 0, usec: 0 },
            rest: [0; 14],
        };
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
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Dist {
        Uniform,
        Zipf(f64),
    }

    impl Dist {
        fn name(&self) -> String {
            match self {
                Dist::Uniform => "uniform".into(),
                Dist::Zipf(t) => format!("zipf{t}"),
            }
        }
    }

    struct Opts {
        configs: Vec<String>,
        threads: Vec<usize>,
        sizes: Vec<usize>,
        dists: Vec<Dist>,
        mixes: Vec<u32>,
        keys: usize,
        warmup: f64,
        duration: f64,
        reps: usize,
        seed: u64,
        sample_every: u64,
        alloc_ops: u64,
        label: String,
        out: Option<String>,
    }

    fn list<T>(s: &str, f: impl Fn(&str) -> T) -> Vec<T> {
        s.split(',').map(|x| f(x.trim())).collect()
    }

    fn expand(names: &str) -> Vec<String> {
        let all = ablation::names();
        let mut out = Vec::new();
        for n in names.split(',').map(str::trim) {
            let group: Vec<String> = match n {
                "ladder" => std::iter::once("plain-copy".to_string())
                    .chain(all.iter().filter(|x| x.starts_with("ladder:")).cloned())
                    .collect(),
                "only" => all.iter().filter(|x| x.starts_with("only:")).cloned().collect(),
                "models" => vec!["model-a".into(), "model-b".into()],
                "stores" => ["plainstore", "plainstore-acct", "plainstore-entry", "store-a", "store-b", "store-c", "store-off"]
                    .map(String::from)
                    .to_vec(),
                "all" => all.clone(),
                other => {
                    assert!(all.iter().any(|x| x == other), "unknown config {other:?}; try --list");
                    vec![other.to_string()]
                }
            };
            for g in group {
                if !out.contains(&g) {
                    out.push(g);
                }
            }
        }
        out
    }

    fn parse(args: &[String]) -> Opts {
        let mut o = Opts {
            configs: expand("ladder,models,stores"),
            threads: vec![1, 2, 4, 8],
            sizes: vec![128, 1024, 4096],
            dists: vec![Dist::Uniform, Dist::Zipf(0.99)],
            mixes: vec![100, 90, 50],
            keys: 100_000,
            warmup: 0.3,
            duration: 1.0,
            reps: 5,
            seed: 1,
            sample_every: 64,
            alloc_ops: 200_000,
            label: "results".into(),
            out: None,
        };
        let mut i = 0;
        while i < args.len() {
            let v = args.get(i + 1).cloned().unwrap_or_default();
            match args[i].as_str() {
                "--configs" => o.configs = expand(&v),
                "--threads" => o.threads = list(&v, |x| x.parse().unwrap()),
                "--value-size" => o.sizes = list(&v, |x| x.parse().unwrap()),
                "--dist" => {
                    o.dists = list(&v, |x| match x {
                        "uniform" => Dist::Uniform,
                        "zipf" => Dist::Zipf(0.99),
                        z => Dist::Zipf(z.strip_prefix("zipf:").expect("uniform, zipf or zipf:THETA").parse().unwrap()),
                    })
                }
                "--mix" => o.mixes = list(&v, |x| x.parse().unwrap()),
                "--keys" => o.keys = v.parse().unwrap(),
                "--warmup" => o.warmup = v.parse().unwrap(),
                "--duration" => o.duration = v.parse().unwrap(),
                "--reps" => o.reps = v.parse().unwrap(),
                "--seed" => o.seed = v.parse().unwrap(),
                "--sample-every" => o.sample_every = v.parse().unwrap(),
                "--alloc-ops" => o.alloc_ops = v.parse().unwrap(),
                "--label" => o.label = v,
                "--out" => o.out = Some(v),
                other => panic!("unknown option {other}"),
            }
            i += 2;
        }
        assert!(o.mixes.iter().all(|m| *m <= 100), "--mix is the read percentage, 0..=100");
        assert!(o.sample_every >= 1);
        o
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key:{i:012}").into_bytes()
    }

    /// One thread's operations: key index in the low 31 bits, write flag on top.
    /// Generated before timing, identical for every configuration.
    fn stream(o: &Opts, dist: Dist, mix: u32, thread: usize, cdf: &[f64], perm: &[u32]) -> Vec<u32> {
        let mut rng = Rng::new(o.seed * 1_000_003 + thread as u64);
        (0..1 << 20)
            .map(|_| {
                let k = match dist {
                    Dist::Uniform => rng.below(o.keys as u64) as u32,
                    Dist::Zipf(_) => {
                        let u = rng.unit();
                        perm[cdf.partition_point(|&c| c < u).min(o.keys - 1)]
                    }
                };
                let write = rng.below(100) >= mix as u64;
                k | (write as u32) << 31
            })
            .collect()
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

    struct Run {
        ops: u64,
        secs: f64,
        cpu_ns: u64,
        lat: Vec<u32>,
    }

    #[inline(always)]
    fn one(t: &dyn Target, c: &Client, keys: &[Vec<u8>], value: &[u8], op: u32) {
        let k = &keys[(op & 0x7fff_ffff) as usize];
        if op >> 31 == 0 {
            t.get(c, k);
        } else {
            t.set(c, k, value);
        }
    }

    fn run(t: &Arc<dyn Target>, keys: &Arc<Vec<Vec<u8>>>, streams: &[Arc<Vec<u32>>], size: usize, secs: f64, sample_every: u64) -> Run {
        let n = streams.len();
        let barrier = Arc::new(Barrier::new(n + 1));
        let stop = Arc::new(AtomicBool::new(false));
        let total = Arc::new(AtomicU64::new(0));
        let handles: Vec<_> = streams
            .iter()
            .map(|s| {
                let (t, keys, s, barrier, stop, total) = (t.clone(), keys.clone(), s.clone(), barrier.clone(), stop.clone(), total.clone());
                std::thread::spawn(move || {
                    let value = vec![b'x'; size];
                    let c = Client::new(usize::MAX);
                    let mut lat: Vec<u32> = Vec::with_capacity(1 << 20);
                    let mask = s.len() - 1;
                    let mut i = 0usize;
                    barrier.wait();
                    while !stop.load(Relaxed) {
                        for _ in 0..sample_every - 1 {
                            one(&*t, &c, &keys, &value, s[i & mask]);
                            i += 1;
                        }
                        let start = Instant::now();
                        one(&*t, &c, &keys, &value, s[i & mask]);
                        let ns = start.elapsed().as_nanos();
                        i += 1;
                        if lat.len() < lat.capacity() {
                            lat.push(ns.min(u32::MAX as u128) as u32);
                        }
                    }
                    total.fetch_add(i as u64, Relaxed);
                    lat
                })
            })
            .collect();
        barrier.wait();
        let (t0, c0) = (Instant::now(), cpu_ns());
        std::thread::sleep(Duration::from_secs_f64(secs));
        stop.store(true, Relaxed);
        let mut lat = Vec::new();
        for h in handles {
            lat.extend(h.join().unwrap());
        }
        Run {
            ops: total.load(Relaxed),
            secs: t0.elapsed().as_secs_f64(),
            cpu_ns: cpu_ns() - c0,
            lat,
        }
    }

    /// Single-threaded, after the timed runs: allocations per operation.
    fn allocs_per_op(t: &dyn Target, keys: &[Vec<u8>], s: &[u32], size: usize, ops: u64) -> f64 {
        let value = vec![b'x'; size];
        let c = Client::new(usize::MAX);
        let mask = s.len() - 1;
        ALLOCS.with(|a| a.set(0));
        COUNTING.store(true, Relaxed);
        for i in 0..ops as usize {
            one(t, &c, keys, &value, s[i & mask]);
        }
        COUNTING.store(false, Relaxed);
        ALLOCS.with(|a| a.get()) as f64 / ops as f64
    }

    fn timer_resolution_ns() -> u64 {
        let mut best = u64::MAX;
        for _ in 0..1000 {
            let a = Instant::now();
            let mut b = Instant::now();
            while b == a {
                b = Instant::now();
            }
            best = best.min((b - a).as_nanos() as u64);
        }
        best
    }

    fn pct(sorted: &[u32], p: f64) -> u32 {
        if sorted.is_empty() {
            return 0;
        }
        sorted[((sorted.len() - 1) as f64 * p).round() as usize]
    }

    fn build(name: &str, keys: &[Vec<u8>], size: usize) -> Arc<dyn Target> {
        let t: Arc<dyn Target> = ablation::build(name, 64).unwrap().into();
        let c = Client::new(usize::MAX);
        let v = vec![b'x'; size];
        for k in keys {
            t.set(&c, k, &v);
        }
        t
    }

    fn bench(o: &Opts) {
        let mut out: Box<dyn Write> = match &o.out {
            Some(p) => Box::new(std::fs::OpenOptions::new().create(true).append(true).open(p).unwrap()),
            None => Box::new(std::io::stdout()),
        };
        let res = timer_resolution_ns();
        let keys: Arc<Vec<Vec<u8>>> = Arc::new((0..o.keys).map(key).collect());
        let mut perm: Vec<u32> = (0..o.keys as u32).collect();
        let mut rng = Rng::new(o.seed ^ 0x5eed);
        for i in (1..perm.len()).rev() {
            perm.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let cells = o.threads.len() * o.sizes.len() * o.dists.len() * o.mixes.len();
        let runs = cells * o.configs.len() * o.reps;
        eprintln!(
            "# {} configs x {} cells x {} reps = {runs} runs, about {:.0} min (warm-up {} s + {} s each, plus prefill)",
            o.configs.len(),
            cells,
            o.reps,
            runs as f64 * (o.warmup + o.duration + 0.15) / 60.0,
            o.warmup,
            o.duration
        );
        let mut order_rng = Rng::new(o.seed ^ 0x0de5);
        for &dist in &o.dists {
            let cdf = match dist {
                Dist::Zipf(theta) => zipf_cdf(o.keys, theta),
                Dist::Uniform => Vec::new(),
            };
            for &mix in &o.mixes {
                for &threads in &o.threads {
                    let streams: Vec<Arc<Vec<u32>>> = (0..threads).map(|t| Arc::new(stream(o, dist, mix, t, &cdf, &perm))).collect();
                    for &size in &o.sizes {
                        let mut allocs: BTreeMap<String, f64> = BTreeMap::new();
                        for rep in 0..o.reps {
                            let mut order = o.configs.clone();
                            for i in (1..order.len()).rev() {
                                order.swap(i, order_rng.below(i as u64 + 1) as usize);
                            }
                            for (pos, name) in order.iter().enumerate() {
                                let t = build(name, &keys, size);
                                if o.warmup > 0.0 {
                                    run(&t, &keys, &streams, size, o.warmup, o.sample_every);
                                }
                                let r = run(&t, &keys, &streams, size, o.duration, o.sample_every);
                                if o.alloc_ops > 0 && !allocs.contains_key(name) {
                                    allocs.insert(name.clone(), allocs_per_op(&*t, &keys, &streams[0], size, o.alloc_ops));
                                }
                                drop(t);
                                let mut lat = r.lat;
                                lat.sort_unstable();
                                let flags = ablation::flags_of(name).map_or("store".into(), ablation::flag_names);
                                writeln!(
                                    out,
                                    "{{\"label\":\"{}\",\"config\":\"{name}\",\"flags\":\"{flags}\",\"threads\":{threads},\"value_size\":{size},\"dist\":\"{}\",\"read_pct\":{mix},\"keys\":{},\"rep\":{rep},\"order_pos\":{pos},\"ops\":{},\"secs\":{:.4},\"ops_per_sec\":{:.0},\"cpu_ns_per_op\":{:.2},\"allocs_per_op\":{:.4},\"p50_ns\":{},\"p99_ns\":{},\"lat_samples\":{},\"sample_every\":{},\"timer_res_ns\":{res}}}",
                                    o.label,
                                    dist.name(),
                                    o.keys,
                                    r.ops,
                                    r.secs,
                                    r.ops as f64 / r.secs,
                                    r.cpu_ns as f64 / r.ops as f64,
                                    allocs.get(name).copied().unwrap_or(f64::NAN),
                                    pct(&lat, 0.5),
                                    pct(&lat, 0.99),
                                    lat.len(),
                                    o.sample_every,
                                )
                                .unwrap();
                                out.flush().unwrap();
                            }
                        }
                    }
                }
            }
        }
    }

    /// Reads JSON lines written by this tool (flat objects, no nesting).
    fn fields(line: &str) -> BTreeMap<String, String> {
        let body = line.trim().trim_start_matches('{').trim_end_matches('}');
        body.split(",\"")
            .filter_map(|kv| {
                let (k, v) = kv.split_once("\":")?;
                Some((k.trim_matches('"').to_string(), v.trim_matches('"').to_string()))
            })
            .collect()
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
        type Cell = (String, String, String, String);
        let mut groups: BTreeMap<(Cell, String), Vec<BTreeMap<String, String>>> = BTreeMap::new();
        let mut order: Vec<String> = Vec::new();
        for line in std::fs::read_to_string(path).unwrap().lines().filter(|l| l.starts_with('{')) {
            let f = fields(line);
            let cell = (
                f["dist"].clone(),
                format!("{:>3}", f["read_pct"]),
                format!("{:>2}", f["threads"]),
                format!("{:>5}", f["value_size"]),
            );
            if !order.contains(&f["config"]) {
                order.push(f["config"].clone());
            }
            groups.entry((cell, f["config"].clone())).or_default().push(f);
        }
        let num = |f: &BTreeMap<String, String>, k: &str| f[k].parse::<f64>().unwrap_or(f64::NAN);
        let mut last: Option<Cell> = None;
        let mut base = f64::NAN;
        let all = ablation::names();
        order.sort_by_key(|c| all.iter().position(|x| x == c));
        let cells: Vec<Cell> = groups.keys().map(|(c, _)| c.clone()).collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        for cell in cells {
            for cfg in &order {
                let Some(runs) = groups.get(&(cell.clone(), cfg.clone())) else { continue };
                if last.as_ref() != Some(&cell) {
                    println!("\n## dist {} read% {} threads {} value {} B", cell.0, cell.1.trim(), cell.2.trim(), cell.3.trim());
                    println!("config        reps  Mops/s med   min     max    spread  vs plain   cpu ns/op  allocs/op  p50 ns  p99 ns");
                    last = Some(cell.clone());
                    base = groups
                        .get(&(cell.clone(), "ladder:0".to_string()))
                        .map(|r| median(&mut r.iter().map(|f| num(f, "ops_per_sec")).collect::<Vec<_>>()))
                        .unwrap_or(f64::NAN);
                }
                let mut ops: Vec<f64> = runs.iter().map(|f| num(f, "ops_per_sec") / 1e6).collect();
                let med = median(&mut ops);
                let (lo, hi) = (ops[0], ops[ops.len() - 1]);
                let cpu = median(&mut runs.iter().map(|f| num(f, "cpu_ns_per_op")).collect::<Vec<_>>());
                let p50 = median(&mut runs.iter().map(|f| num(f, "p50_ns")).collect::<Vec<_>>());
                let p99 = median(&mut runs.iter().map(|f| num(f, "p99_ns")).collect::<Vec<_>>());
                let allocs = runs.iter().map(|f| num(f, "allocs_per_op")).find(|a| !a.is_nan()).unwrap_or(f64::NAN);
                println!(
                    "{cfg:<13} {:>4}  {med:>8.3}  {lo:>7.3} {hi:>7.3}  {:>5.1}%  {:>+6.1}%  {cpu:>9.1}  {allocs:>9.3}  {p50:>6.0}  {p99:>6.0}",
                    runs.len(),
                    (hi - lo) / med * 100.0,
                    (med * 1e6 / base - 1.0) * 100.0
                );
            }
        }
    }

    pub fn main() {
        let args: Vec<String> = std::env::args().skip(1).collect();
        match args.first().map(String::as_str) {
            Some("--list") => {
                for n in ablation::names() {
                    let flags = ablation::flags_of(&n).map_or("(real store)".into(), ablation::flag_names);
                    println!("{n:<18} {flags}");
                }
            }
            Some("--summarize") => summarize(&args[1]),
            _ => bench(&parse(&args)),
        }
    }
}
