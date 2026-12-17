//! Hot/cold isolation experiment (HOT-COLD-ISOLATION.md). Loads `--keys`
//! values, keeps the first `--hot-keys` resident and demotes the rest, then
//! runs each cell of `--cells`: command workers serve GETs from closed-loop
//! hot clients and from a separate, rate-paced cold-client population.
//!
//! Modes: `sync` (the worker waits for its cold read), `park` (the worker
//! parks the command and moves on; the I/O thread re-dispatches it) and
//! `coalesce` (park, and concurrent reads of one record share one I/O).
//! Prints one JSON line for the load and one per cell; exits 1 on a wrong value.
//!
//!   tierpoc-iso --keys 200000 --hot-keys 20000 --data-dir tmp-data \
//!       --cells 'mode=sync,cold=0;mode=park,cold=10000;mode=sync,cold=1000,delay_us=1000'
//!
//! Cell keys: mode, cold (reads/s, 0, or `sat` = unpaced), delay_us (per
//! file call, via FaultyFile), stall_ms (reads held at the gate from a third
//! of the run), skew (cold reads go to this many keys only; 0 = all).

#[cfg(loom)]
fn main() {}

#[cfg(not(loom))]
fn main() {
    imp::main()
}

#[cfg(not(loom))]
mod imp {
    use std::collections::HashMap;
    use std::fmt::Write as _;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, AtomicU8, Ordering::Relaxed};
    use std::sync::mpsc::{channel, Receiver, Sender};
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    use tierpoc::disk::DiskConfig;
    use tierpoc::file::Faults;
    use tierpoc::io::IoConfig;
    use tierpoc::park::{Joined, Lookup, ParkLimit, Parked};
    use tierpoc::*;

    struct Args {
        keys: u64,
        hot_keys: u64,
        value_size: usize,
        data_dir: PathBuf,
        segment_size: u64,
        io_threads: usize,
        io_max_ops: usize,
        max_parked: usize,
        workers: usize,
        hot_clients: usize,
        cold_clients: usize,
        warmup: f64,
        secs: f64,
        nocache: bool,
        load_threads: usize,
        max_memory: u64,
        cells: String,
        label: String,
        seed: u64,
    }

    fn size(s: &str) -> u64 {
        let (num, mul) = match s.as_bytes().last() {
            Some(b'K' | b'k') => (&s[..s.len() - 1], 1 << 10),
            Some(b'M' | b'm') => (&s[..s.len() - 1], 1 << 20),
            Some(b'G' | b'g') => (&s[..s.len() - 1], 1 << 30),
            _ => (s, 1),
        };
        num.parse::<u64>().unwrap_or_else(|_| panic!("bad size {s:?}")) * mul
    }

    fn args() -> Args {
        let mut a = Args {
            keys: 200_000,
            hot_keys: 20_000,
            value_size: 1024,
            data_dir: PathBuf::from("tmp-data"),
            segment_size: 256 << 20,
            io_threads: 4,
            io_max_ops: 64,
            max_parked: 1024,
            workers: 4,
            hot_clients: 8,
            cold_clients: 16,
            warmup: 1.0,
            secs: 5.0,
            nocache: false,
            load_threads: 4,
            max_memory: 0,
            cells: "mode=sync,cold=0".into(),
            label: "smoke".into(),
            seed: 1,
        };
        let mut it = std::env::args().skip(1);
        while let Some(flag) = it.next() {
            if flag == "--nocache" {
                a.nocache = true;
                continue;
            }
            let val = it.next().unwrap_or_else(|| panic!("{flag} needs a value"));
            match flag.as_str() {
                "--keys" => a.keys = size(&val),
                "--hot-keys" => a.hot_keys = size(&val),
                "--value-size" => a.value_size = size(&val) as usize,
                "--data-dir" => a.data_dir = PathBuf::from(val),
                "--segment-size" => a.segment_size = size(&val),
                "--io-threads" => a.io_threads = val.parse().unwrap(),
                "--io-max-ops" => a.io_max_ops = val.parse().unwrap(),
                "--max-parked" => a.max_parked = val.parse().unwrap(),
                "--workers" => a.workers = val.parse().unwrap(),
                "--hot-clients" => a.hot_clients = val.parse().unwrap(),
                "--cold-clients" => a.cold_clients = val.parse().unwrap(),
                "--warmup" => a.warmup = val.parse().unwrap(),
                "--secs" => a.secs = val.parse().unwrap(),
                "--load-threads" => a.load_threads = val.parse().unwrap(),
                "--max-memory" => a.max_memory = size(&val),
                "--cells" => a.cells = val,
                "--label" => a.label = val,
                "--seed" => a.seed = val.parse().unwrap(),
                other => panic!("unknown argument {other}"),
            }
        }
        assert!(a.hot_keys >= 1 && a.hot_keys < a.keys);
        a
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Mode {
        Sync,
        Park,
        Coalesce,
    }

    #[derive(Clone, Debug)]
    struct Cell {
        spec: String,
        mode: Mode,
        /// Cold reads per second; 0 = none, `u64::MAX` = unpaced.
        cold: u64,
        delay: Duration,
        stall: Duration,
        skew: u64,
        /// Overrides `--cold-clients`; more clients than op slots can overload the pool.
        cold_clients: Option<usize>,
    }

    fn cells(s: &str) -> Vec<Cell> {
        s.split(';')
            .filter(|c| !c.trim().is_empty())
            .map(|spec| {
                let mut c = Cell {
                    spec: spec.trim().to_string(),
                    mode: Mode::Sync,
                    cold: 0,
                    delay: Duration::ZERO,
                    stall: Duration::ZERO,
                    skew: 0,
                    cold_clients: None,
                };
                for kv in spec.trim().split(',') {
                    let (k, v) = kv.split_once('=').unwrap_or_else(|| panic!("bad cell item {kv:?}"));
                    match k {
                        "mode" => {
                            c.mode = match v {
                                "sync" => Mode::Sync,
                                "park" => Mode::Park,
                                "coalesce" => Mode::Coalesce,
                                _ => panic!("mode {v}"),
                            }
                        }
                        "cold" => c.cold = if v == "sat" { u64::MAX } else { v.parse().unwrap() },
                        "delay_us" => c.delay = Duration::from_micros(v.parse().unwrap()),
                        "stall_ms" => c.stall = Duration::from_millis(v.parse().unwrap()),
                        "skew" => c.skew = v.parse().unwrap(),
                        "cc" => c.cold_clients = Some(v.parse().unwrap()),
                        _ => panic!("unknown cell key {k}"),
                    }
                }
                c
            })
            .collect()
    }

    fn key(i: u64) -> Vec<u8> {
        format!("key:{i:012}").into_bytes()
    }

    fn word(i: u64, j: u64) -> u64 {
        (i ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(j * 2 + 1).rotate_left((j % 61) as u32)
    }

    fn value(i: u64, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len + 8);
        let mut j = 0;
        while out.len() < len {
            out.extend_from_slice(&word(i, j).to_le_bytes());
            j += 1;
        }
        out.truncate(len);
        out
    }

    fn check(i: u64, b: &[u8], len: usize) -> bool {
        b.len() == len && b.chunks(8).enumerate().all(|(j, c)| c == &word(i, j as u64).to_le_bytes()[..c.len()])
    }

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// Log-linear latency histogram in ns, 64 sub-buckets per power of two.
    #[derive(Clone)]
    struct Hist {
        b: Vec<u64>,
        n: u64,
        sum: u128,
        max: u64,
    }

    impl Hist {
        fn new() -> Hist {
            Hist {
                b: vec![0; 60 * 64],
                n: 0,
                sum: 0,
                max: 0,
            }
        }

        fn add(&mut self, v: u64) {
            let msb = 63 - v.max(1).leading_zeros();
            let i = if msb < 6 { v as usize } else { ((msb as usize - 5) << 6) + ((v >> (msb - 6)) & 63) as usize };
            self.b[i] += 1;
            self.n += 1;
            self.sum += v as u128;
            self.max = self.max.max(v);
        }

        fn merge(&mut self, o: &Hist) {
            for (a, b) in self.b.iter_mut().zip(&o.b) {
                *a += b;
            }
            self.n += o.n;
            self.sum += o.sum;
            self.max = self.max.max(o.max);
        }

        fn pct(&self, p: f64) -> u64 {
            if self.n == 0 {
                return 0;
            }
            let want = ((self.n as f64 * p / 100.0).ceil() as u64).max(1);
            let mut seen = 0;
            for (i, c) in self.b.iter().enumerate() {
                seen += c;
                if seen >= want {
                    let (bk, s) = (i >> 6, (i & 63) as u64);
                    // Upper edge of the bucket, capped by the largest sample.
                    let hi = if bk == 0 { s } else { ((64 + s + 1) << (bk - 1)) - 1 };
                    return hi.min(self.max);
                }
            }
            self.max
        }

        fn json(&self, secs: f64) -> String {
            format!(
                r#"{{"n": {}, "per_sec": {:.0}, "mean_ns": {}, "p50_ns": {}, "p99_ns": {}, "p999_ns": {}, "max_ns": {}}}"#,
                self.n,
                self.n as f64 / secs,
                if self.n == 0 { 0 } else { (self.sum / self.n as u128) as u64 },
                self.pct(50.0),
                self.pct(99.0),
                self.pct(99.9),
                self.max
            )
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Class {
        Resident,
        Disk,
        Busy,
        Error,
        Wrong,
    }

    struct Req {
        client: usize,
        key: u64,
    }

    enum Msg {
        Get(Req),
        /// A parked read's `on_done` fired.
        Done(usize),
        /// Bytes another worker read for a joined command.
        Shared(usize, Result<Bytes, Error>),
        Stop,
    }

    #[derive(Default)]
    struct Counters {
        pool_wait_retries: AtomicU64,
        joined: AtomicU64,
        leaders: AtomicU64,
    }

    struct Ctx<'s> {
        store: &'s Store,
        mode: Mode,
        value_size: usize,
        limit: ParkLimit,
        /// (extent, version) -> joined commands, as (worker, slot).
        inflight: Mutex<HashMap<(u32, u64), Vec<(usize, usize)>>>,
        workers: Vec<Sender<Msg>>,
        replies: Vec<Sender<Class>>,
        counters: Counters,
    }

    enum Waiting<'s, 'c> {
        Leader(Parked<'s, 'c>),
        Joined(Joined<'s, 'c>),
    }

    struct Slot<'s, 'c> {
        req: Req,
        wait: Waiting<'s, 'c>,
    }

    fn classify(r: Result<Reply<'_>, Error>, key: u64, len: usize) -> Class {
        match r {
            Ok(r) => match &r.value {
                Value::Bulk(b) if check(key, b, len) => Class::Disk,
                _ => Class::Wrong,
            },
            Err(Error::Busy) => Class::Busy,
            Err(_) => Class::Error,
        }
    }

    fn worker(ctx: &Ctx, me: usize, rx: Receiver<Msg>) {
        let c = Client::new(usize::MAX);
        let s = ctx.store;
        let mut slots: Vec<Option<Slot>> = Vec::new();
        let mut free: Vec<usize> = Vec::new();
        let mut live = 0usize;
        let mut stopping = false;
        let reply = |client: usize, class: Class| {
            let _ = ctx.replies[client].send(class);
        };
        while !(stopping && live == 0) {
            match rx.recv().unwrap() {
                Msg::Stop => stopping = true,
                Msg::Get(req) => {
                    let cap = match s.lookup(&key(req.key)) {
                        Lookup::Value(Some(b)) => {
                            let ok = check(req.key, &b, ctx.value_size);
                            drop(s.reply_hot(&c, Some(b)));
                            reply(req.client, if ok { Class::Resident } else { Class::Wrong });
                            continue;
                        }
                        Lookup::Value(None) => {
                            reply(req.client, Class::Wrong);
                            continue;
                        }
                        Lookup::Cold(cap) => cap,
                    };
                    if ctx.mode == Mode::Sync {
                        reply(req.client, sync_read(ctx, &c, req.key, cap));
                        continue;
                    }
                    if !ctx.limit.try_take() {
                        reply(req.client, Class::Busy);
                        continue;
                    }
                    let id = free.pop().unwrap_or_else(|| {
                        slots.push(None);
                        slots.len() - 1
                    });
                    let tx = ctx.workers[me].clone();
                    let on_done = Box::new(move || {
                        let _ = tx.send(Msg::Done(id));
                    });
                    let k = key(req.key);
                    let started = if ctx.mode == Mode::Coalesce {
                        // Held across `park` so a failed leader never strands a joiner.
                        let mut inflight = ctx.inflight.lock().unwrap();
                        match inflight.get_mut(&cap.record()) {
                            Some(waiters) => s.join(&c, cap).map(|j| {
                                waiters.push((me, id));
                                ctx.counters.joined.fetch_add(1, Relaxed);
                                Waiting::Joined(j)
                            }),
                            None => {
                                let rec = cap.record();
                                s.park(&c, &k, cap, on_done).map(|p| {
                                    inflight.insert(rec, Vec::new());
                                    ctx.counters.leaders.fetch_add(1, Relaxed);
                                    Waiting::Leader(p)
                                })
                            }
                        }
                    } else {
                        s.park(&c, &k, cap, on_done).map(Waiting::Leader)
                    };
                    match started {
                        Ok(wait) => {
                            slots[id] = Some(Slot { req, wait });
                            live += 1;
                        }
                        Err(e) => {
                            free.push(id);
                            ctx.limit.put();
                            reply(req.client, if e == Error::Busy { Class::Busy } else { Class::Error });
                        }
                    }
                }
                Msg::Done(id) => {
                    let Slot { req, wait } = slots[id].take().expect("done for an empty slot");
                    let Waiting::Leader(p) = wait else { unreachable!("joined slots get Shared") };
                    let waiters = if ctx.mode == Mode::Coalesce {
                        // Removed while this capture still pins the extent id.
                        ctx.inflight.lock().unwrap().remove(&p.record()).unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    let res = p.resume();
                    let shared = match &res {
                        Ok(r) => match &r.value {
                            Value::Bulk(b) => Ok(b.clone()),
                            _ => Err(Error::Corrupt),
                        },
                        Err(e) => Err(*e),
                    };
                    for (w, slot) in waiters {
                        let _ = ctx.workers[w].send(Msg::Shared(slot, shared.clone()));
                    }
                    reply(req.client, classify(res, req.key, ctx.value_size));
                    free.push(id);
                    live -= 1;
                    ctx.limit.put();
                }
                Msg::Shared(id, res) => {
                    let Slot { req, wait } = slots[id].take().expect("shared for an empty slot");
                    let Waiting::Joined(j) = wait else { unreachable!("leaders get Done") };
                    reply(req.client, classify(res.and_then(|b| j.resume(b)), req.key, ctx.value_size));
                    free.push(id);
                    live -= 1;
                    ctx.limit.put();
                }
            }
        }
    }

    /// The worker itself waits for the read; a full pool makes it wait too.
    fn sync_read<'s>(ctx: &Ctx<'s>, c: &Client, k: u64, mut cap: tierpoc::park::Captured<'s>) -> Class {
        let kb = key(k);
        loop {
            match ctx.store.park(c, &kb, cap, Box::new(|| {})) {
                Ok(p) => return classify(p.resume(), k, ctx.value_size),
                Err(Error::Busy) => {
                    ctx.counters.pool_wait_retries.fetch_add(1, Relaxed);
                    std::thread::sleep(Duration::from_micros(20));
                    cap = match ctx.store.lookup(&kb) {
                        Lookup::Cold(c) => c,
                        Lookup::Value(_) => return Class::Wrong,
                    };
                }
                Err(_) => return Class::Error,
            }
        }
    }

    #[derive(Clone)]
    struct ClientOut {
        hist: [Hist; 2],
        classes: [[u64; 5]; 2],
    }

    const WARMUP: u8 = 0;
    const MEASURE: u8 = 1;
    const STOP: u8 = 2;

    #[allow(clippy::too_many_arguments)]
    fn client(ctx: &Ctx, id: usize, rx: Receiver<Class>, hot: bool, a: &Args, cell: &Cell, phase: &AtomicU8, seed: u64) -> ClientOut {
        let mut out = ClientOut {
            hist: [Hist::new(), Hist::new()],
            classes: [[0; 5]; 2],
        };
        let mut rng = Rng(seed | 1);
        let w = &ctx.workers[id % ctx.workers.len()];
        let cold_n = if cell.skew > 0 { cell.skew.min(a.keys - a.hot_keys) } else { a.keys - a.hot_keys };
        let cold_clients = cell.cold_clients.unwrap_or(a.cold_clients);
        let period = (!hot && cell.cold != u64::MAX).then(|| Duration::from_secs_f64(cold_clients as f64 / cell.cold as f64));
        let mut next = Instant::now() + period.map_or(Duration::ZERO, |p| p.mul_f64((rng.below(1000) as f64) / 1000.0));
        loop {
            let ph = phase.load(Relaxed);
            if ph == STOP {
                return out;
            }
            if let Some(p) = period {
                let now = Instant::now();
                if now < next {
                    std::thread::sleep(next - now);
                }
                next += p;
                // Behind by more than ten periods: drop the backlog, don't burst.
                if next + p * 10 < Instant::now() {
                    next = Instant::now();
                }
            }
            let k = if hot { rng.below(a.hot_keys) } else { a.hot_keys + rng.below(cold_n) };
            let t = Instant::now();
            w.send(Msg::Get(Req { client: id, key: k })).unwrap();
            let class = rx.recv().unwrap();
            let ns = t.elapsed().as_nanos() as u64;
            if ph == MEASURE {
                let ci = class as usize;
                out.classes[hot as usize][ci] += 1;
                match class {
                    Class::Resident => out.hist[0].add(ns),
                    Class::Disk => out.hist[1].add(ns),
                    _ => {}
                }
            }
            if class == Class::Busy {
                // A client backs off a little after Busy instead of spinning.
                std::thread::sleep(Duration::from_micros(100));
            }
        }
    }

    fn ubc_resident(files: &[PathBuf]) -> (u64, u64) {
        use std::os::fd::AsRawFd;
        extern "C" {
            fn mmap(addr: *mut u8, len: usize, prot: i32, flags: i32, fd: i32, off: i64) -> *mut u8;
            fn munmap(addr: *mut u8, len: usize) -> i32;
            fn mincore(addr: *mut u8, len: usize, vec: *mut u8) -> i32;
            fn getpagesize() -> i32;
        }
        // SAFETY: getpagesize has no preconditions.
        let page = unsafe { getpagesize() } as usize;
        let (mut res, mut total) = (0u64, 0u64);
        for f in files {
            let Ok(file) = std::fs::File::open(f) else { continue };
            let len = file.metadata().map(|m| m.len() as usize).unwrap_or(0);
            if len == 0 {
                continue;
            }
            // SAFETY: a read-only shared mapping of a file we keep open; only mincore touches it.
            unsafe {
                let p = mmap(std::ptr::null_mut(), len, 1, 1, file.as_raw_fd(), 0);
                if p as isize == -1 {
                    continue;
                }
                let mut v = vec![0u8; len.div_ceil(page)];
                if mincore(p, len, v.as_mut_ptr()) == 0 {
                    res += v.iter().filter(|b| **b & 1 != 0).count() as u64;
                    total += v.len() as u64;
                }
                munmap(p, len);
            }
        }
        (res, total)
    }

    fn load(s: &Store, a: &Args) -> String {
        let t = Instant::now();
        let failed = AtomicU64::new(0);
        let per = a.keys.div_ceil(a.load_threads as u64);
        std::thread::scope(|sc| {
            for th in 0..a.load_threads as u64 {
                let failed = &failed;
                sc.spawn(move || {
                    let c = Client::new(usize::MAX);
                    for i in th * per..((th + 1) * per).min(a.keys) {
                        s.set(&c, &key(i), value(i, a.value_size)).unwrap();
                        if i >= a.hot_keys {
                            // A full pool is transient here: retry.
                            loop {
                                match s.demote(&key(i)) {
                                    Demote::Done => break,
                                    Demote::Failed(Error::Busy) => std::thread::yield_now(),
                                    _ => {
                                        failed.fetch_add(1, Relaxed);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                });
            }
        });
        let secs = t.elapsed().as_secs_f64();
        let res = s.residency();
        let ts = s.tier_stats();
        let (ubc, pages) = ubc_resident(&ts.files);
        let m = s.memory();
        format!(
            r#"{{"kind": "load", "label": "{}", "keys": {}, "hot_keys": {}, "value_size": {}, "nocache": {}, "secs": {secs:.2}, "demote_failed": {}, "resident_keys": {}, "cold_keys": {}, "segments": {}, "segment_bytes": {}, "ubc_resident_pages": {ubc}, "segment_pages": {pages}, "memory_total": {}, "io_memory_bound": {}}}"#,
            a.label,
            a.keys,
            a.hot_keys,
            a.value_size,
            a.nocache,
            failed.load(Relaxed),
            res.hot_keys,
            res.cold_keys,
            ts.segments,
            ts.segment_bytes,
            m.total,
            m.io_reserved,
        )
    }

    fn run_cell(s: &Store, a: &Args, cell: &Cell, n: usize) -> (String, bool) {
        let plan = s.faults().expect("the store always has a fault plan");
        plan.set(Faults {
            delay: cell.delay,
            ..Faults::default()
        });
        let files = s.tier_stats().files;
        let ubc_before = ubc_resident(&files);
        let mut wtx = Vec::new();
        let mut wrx = Vec::new();
        for _ in 0..a.workers {
            let (t, r) = channel();
            wtx.push(t);
            wrx.push(r);
        }
        let cold_clients = if cell.cold > 0 { cell.cold_clients.unwrap_or(a.cold_clients) } else { 0 };
        let clients = a.hot_clients + cold_clients;
        let mut ctx_tx = Vec::new();
        let mut crx = Vec::new();
        for _ in 0..clients {
            let (t, r) = channel();
            ctx_tx.push(t);
            crx.push(r);
        }
        let ctx = Ctx {
            store: s,
            mode: cell.mode,
            value_size: a.value_size,
            limit: ParkLimit::new(a.max_parked),
            inflight: Mutex::new(HashMap::new()),
            workers: wtx,
            replies: ctx_tx,
            counters: Counters::default(),
        };
        let phase = AtomicU8::new(WARMUP);
        let mut st0 = s.stats();
        let mut io0 = s.tier_stats().io;
        let mem0 = s.memory();
        let (mut depth_sum, mut depth_n, mut depth_max, mut ops_max) = (0u64, 0u64, 0usize, 0usize);
        let mut tier_reads_max = 0usize;
        let mut io1 = io0;
        let mut st1 = st0;
        let mut counts = [0u64; 3];
        let mut refused = 0;
        let mut stalled = Duration::ZERO;
        let outs: Vec<ClientOut> = std::thread::scope(|sc| {
            let ctx = &ctx;
            for (i, r) in wrx.into_iter().enumerate() {
                sc.spawn(move || worker(ctx, i, r));
            }
            let phase = &phase;
            let handles: Vec<_> = crx
                .into_iter()
                .enumerate()
                .map(|(i, r)| {
                    let hot = i < a.hot_clients;
                    let seed = a.seed ^ ((n as u64) << 32) ^ (i as u64 * 0x9e37_79b9);
                    sc.spawn(move || client(ctx, i, r, hot, a, cell, phase, seed))
                })
                .collect();
            std::thread::sleep(Duration::from_secs_f64(a.warmup));
            ctx.limit.reset_peak();
            st0 = s.stats();
            io0 = s.tier_stats().io;
            ctx.counters.leaders.store(0, Relaxed);
            ctx.counters.joined.store(0, Relaxed);
            ctx.counters.pool_wait_retries.store(0, Relaxed);
            let refused0 = ctx.limit.refused();
            phase.store(MEASURE, Relaxed);
            let t0 = Instant::now();
            let end = t0 + Duration::from_secs_f64(a.secs);
            let stall_at = t0 + Duration::from_secs_f64(a.secs / 3.0);
            let mut stall_open: Option<Instant> = None;
            while Instant::now() < end {
                let now = Instant::now();
                if !cell.stall.is_zero() && stall_open.is_none() && stalled.is_zero() && now >= stall_at {
                    plan.close_gate(true, false);
                    stall_open = Some(now);
                }
                if let Some(since) = stall_open {
                    if now >= since + cell.stall {
                        plan.open_gate();
                        stalled = now - since;
                        stall_open = None;
                    }
                }
                let d = ctx.limit.now();
                depth_sum += d as u64;
                depth_n += 1;
                depth_max = depth_max.max(d);
                let io = s.tier_stats().io;
                ops_max = ops_max.max(io.live_ops);
                tier_reads_max = tier_reads_max.max(s.memory().tier_reads);
                std::thread::sleep(Duration::from_millis(5));
            }
            if stall_open.is_some() {
                plan.open_gate();
            }
            io1 = s.tier_stats().io;
            st1 = s.stats();
            counts = [&ctx.counters.leaders, &ctx.counters.joined, &ctx.counters.pool_wait_retries].map(|c| c.load(Relaxed));
            refused = ctx.limit.refused() - refused0;
            phase.store(STOP, Relaxed);
            let outs: Vec<ClientOut> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            for w in &ctx.workers {
                w.send(Msg::Stop).unwrap();
            }
            outs
        });
        plan.set(Faults::default());
        let idle = s.wait_idle(Duration::from_secs(30));
        let leaks = s.leaks();
        let mem1 = s.memory();
        let ubc_after = ubc_resident(&files);

        let mut hot_res = Hist::new();
        let mut cold = [Hist::new(), Hist::new()];
        let mut classes = [[0u64; 5]; 2];
        for (i, o) in outs.iter().enumerate() {
            if i < a.hot_clients {
                hot_res.merge(&o.hist[0]);
            } else {
                cold[0].merge(&o.hist[0]);
                cold[1].merge(&o.hist[1]);
            }
            for p in 0..2 {
                for c in 0..5 {
                    classes[p][c] += o.classes[p][c];
                }
            }
        }
        let wrong = classes[0][Class::Wrong as usize] + classes[1][Class::Wrong as usize];
        let errors = classes[0][Class::Error as usize] + classes[1][Class::Error as usize];
        // Hot clients only ever read resident keys; a disk class there is a misclassification.
        let hot_saw_disk = classes[1][Class::Disk as usize];
        let ok = wrong == 0 && errors == 0 && hot_saw_disk == 0 && idle && leaks.is_empty() && mem1.tier_reads == 0;
        let secs = a.secs;
        let mode = match cell.mode {
            Mode::Sync => "sync",
            Mode::Park => "park",
            Mode::Coalesce => "coalesce",
        };
        let mut j = String::new();
        let _ = write!(
            j,
            r#"{{"kind": "cell", "label": "{}", "n": {n}, "spec": "{}", "mode": "{mode}", "cold_target": {}, "delay_us": {}, "stall_ms": {}, "stalled_ms": {}, "skew": {}, "nocache": {}, "workers": {}, "hot_clients": {}, "cold_clients": {}, "io_threads": {}, "io_max_ops": {}, "max_parked": {}, "secs": {secs}, "#,
            a.label,
            cell.spec,
            if cell.cold == u64::MAX { -1 } else { cell.cold as i64 },
            cell.delay.as_micros(),
            cell.stall.as_millis(),
            stalled.as_millis(),
            cell.skew,
            a.nocache,
            a.workers,
            a.hot_clients,
            cold_clients,
            a.io_threads,
            a.io_max_ops,
            a.max_parked,
        );
        let _ = write!(
            j,
            r#""hot_get": {}, "cold_get_disk": {}, "cold_get_resident": {}, "#,
            hot_res.json(secs),
            cold[1].json(secs),
            cold[0].json(secs)
        );
        let cc = classes[0];
        let _ = write!(
            j,
            r#""cold_replies": {{"resident": {}, "disk": {}, "busy": {}, "error": {}, "wrong": {}}}, "hot_replies_not_resident": {}, "#,
            cc[0],
            cc[1],
            cc[2],
            cc[3],
            cc[4],
            classes[1][1] + classes[1][2] + classes[1][3] + classes[1][4],
        );
        let _ = write!(
            j,
            r#""parked": {{"mean": {:.1}, "max_sampled": {depth_max}, "peak": {}, "refused_full": {}}}, "io": {{"reads": {}, "read_bytes": {}, "busy": {}, "max_live_ops_sampled": {ops_max}, "errors": {}}}, "sync_pool_wait_retries": {}, "coalesce": {{"leaders": {}, "joined": {}}}, "#,
            depth_sum as f64 / depth_n.max(1) as f64,
            ctx.limit.peak(),
            refused,
            io1.reads - io0.reads,
            io1.read_bytes - io0.read_bytes,
            io1.busy - io0.busy,
            io1.errors - io0.errors,
            counts[2],
            counts[0],
            counts[1],
        );
        let _ = write!(
            j,
            r#""memory": {{"total_before": {}, "total_after": {}, "tier_reads_max_sampled": {tier_reads_max}, "tier_reads_after": {}, "budget_max_seen": {}}}, "ubc": {{"before": [{}, {}], "after": [{}, {}]}}, "store": {{"corrupt": {}, "io_errors": {}, "busy": {}, "cancelled": {}}}, "idle": {idle}, "leaks": {}, "ok": {ok}}}"#,
            mem0.total,
            mem1.total,
            mem1.tier_reads,
            s.reply_budget().max_seen(),
            ubc_before.0,
            ubc_before.1,
            ubc_after.0,
            ubc_after.1,
            st1.corrupt - st0.corrupt,
            st1.io_errors - st0.io_errors,
            st1.busy - st0.busy,
            st1.cancelled - st0.cancelled,
            leaks.len(),
        );
        (j, ok)
    }

    fn free_bytes(dir: &Path) -> Option<u64> {
        let out = std::process::Command::new("df").arg("-k").arg(dir).output().ok()?;
        let line = String::from_utf8_lossy(&out.stdout).lines().nth(1)?.to_string();
        line.split_whitespace().nth(3)?.parse::<u64>().ok().map(|k| k * 1024)
    }

    pub fn main() {
        let a = args();
        let cells = cells(&a.cells);
        let record = (tierpoc::record::HEADER + 16 + a.value_size + 4) as u64;
        let need = (a.keys - a.hot_keys) * record;
        assert!(need <= 4 << 30, "data set {need} B is over the 4 GB cap");
        std::fs::create_dir_all(&a.data_dir).unwrap();
        let free = free_bytes(&a.data_dir).unwrap_or(0);
        assert!(free > need * 2 + (8 << 30), "only {free} B free for {need} B of segments");
        let max_disk = need.div_ceil(a.segment_size) * a.segment_size + 2 * a.segment_size;
        let dir = a.data_dir.join(format!("iso-{}", std::process::id()));
        let io = IoConfig {
            threads: a.io_threads,
            max_ops: a.io_max_ops,
            max_buffers: a.io_max_ops,
            max_bytes: (a.io_max_ops * record as usize * 2).max(1 << 20),
            verify_writes: false,
        };
        let cfg = Config {
            arch: Arch::B,
            promote: Promote::Never,
            max_memory: (a.max_memory > 0).then_some(a.max_memory as usize),
            tier: TierKind::Disk(DiskConfig {
                segment_size: a.segment_size,
                max_disk,
                io,
                faults: Some((a.seed, Faults::default())),
                nocache: a.nocache,
                ..DiskConfig::new(&dir)
            }),
            ..Config::default()
        };
        let s = Store::new(cfg);
        println!("{}", load(&s, &a));
        let mut all_ok = true;
        for (n, cell) in cells.iter().enumerate() {
            let (line, ok) = run_cell(&s, &a, cell, n);
            println!("{line}");
            all_ok &= ok;
        }
        drop(s);
        let _ = std::fs::remove_dir(&dir);
        if !all_ok {
            std::process::exit(1);
        }
    }
}
