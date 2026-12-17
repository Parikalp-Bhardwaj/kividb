//! Strict memory mode (`Config::max_memory`): one cap on resident and
//! retained values, tier-read results, I/O buffers and key metadata, with
//! write admission. GLOBAL-MEMORY-BOUND-VALIDATION.md. A counting global
//! allocator measures what is really live; the tests in this binary take a
//! lock so they do not run at the same time.
#![cfg(not(loom))]

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::{assert_clean, open_with, Backend, Fixture};
use tierpoc::disk::DiskConfig;
use tierpoc::file::Faults;
use tierpoc::io::IoConfig;
use tierpoc::*;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
/// The same for requested sizes, without the allocator's rounding.
static LIVE_REQ: AtomicUsize = AtomicUsize::new(0);
static PEAK_REQ: AtomicUsize = AtomicUsize::new(0);
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

#[cfg(target_os = "macos")]
extern "C" {
    fn malloc_size(ptr: *const u8) -> usize;
}

/// What the allocator really hands out (macOS size classes), else the request.
fn usable(ptr: *const u8, layout: Layout) -> usize {
    #[cfg(target_os = "macos")]
    if layout.align() <= 16 {
        return unsafe { malloc_size(ptr) };
    }
    let _ = ptr;
    layout.size()
}

fn grew(n: usize, req: usize) {
    let now = LIVE.fetch_add(n, Relaxed) + n;
    PEAK.fetch_max(now, Relaxed);
    let now = LIVE_REQ.fetch_add(req, Relaxed) + req;
    PEAK_REQ.fetch_max(now, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = System.alloc(l);
        if !p.is_null() {
            grew(usable(p, l), l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(usable(p, l), Relaxed);
        LIVE_REQ.fetch_sub(l.size(), Relaxed);
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, size: usize) -> *mut u8 {
        let old = usable(p, l);
        let q = System.realloc(p, l, size);
        if !q.is_null() {
            LIVE.fetch_sub(old, Relaxed);
            LIVE_REQ.fetch_sub(l.size(), Relaxed);
            grew(usable(q, Layout::from_size_align_unchecked(size, l.align())), size);
        }
        q
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// I/O pool sized so its buffer bound is small: 4 buffers x 2 x 64 KiB.
const IO_RESERVE: usize = 4 * 2 * (64 << 10);

fn store(cfg: Config) -> Fixture {
    open_with(Backend::Disk, cfg, |d| DiskConfig {
        segment_size: 1 << 20,
        io: IoConfig {
            threads: 2,
            max_ops: 4,
            max_bytes: 64 << 10,
            max_buffers: 4,
            verify_writes: false,
        },
        faults: Some((3, Faults::default())),
        ..d
    })
}

fn value(i: usize, len: usize) -> Bytes {
    (0..len).map(|j| (i * 31 + j * 7) as u8).collect::<Vec<u8>>().into()
}

fn key(i: usize) -> Vec<u8> {
    format!("k{i}").into_bytes()
}

/// `used` must be exactly what the store owns at quiescence.
fn check_accounting(s: &Store) {
    let m = s.memory();
    assert_eq!(m.tier_reads, 0, "{m:?}");
    assert_eq!(m.resident, s.residency().hot_value_bytes);
    assert_eq!(m.total, m.io_reserved + m.retained + (m.resident + m.metadata) as usize, "{m:?}");
}

#[test]
fn writes_are_admitted_against_one_cap() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for promote in [Promote::Never, Promote::Always] {
        let per = 1000 + key_overhead(b"k0");
        let cap = IO_RESERVE + 10 * per;
        let s = store(Config {
            max_memory: Some(cap),
            promote,
            ..Config::default()
        });
        let c = Client::new(usize::MAX);
        let used = || s.reply_budget().used();
        assert_eq!(s.memory().io_reserved, IO_RESERVE);
        for i in 0..10 {
            s.set(&c, &key(i), value(i, 1000)).unwrap();
        }
        assert_eq!((used(), s.reply_budget().max_seen()), (cap, cap));
        assert_eq!(s.set(&c, b"k10", value(10, 1000)).unwrap_err(), Error::OutOfMemory);
        assert_eq!((s.peek(b"k10"), used()), (None, cap), "a refused SET changed nothing");

        s.set(&c, b"k0", value(20, 1000)).unwrap();
        assert_eq!(used(), cap, "a same-size overwrite frees what it adds");
        assert_eq!(s.set(&c, b"k0", value(21, 1001)).unwrap_err(), Error::OutOfMemory);

        let held = s.get(&c, b"k1").unwrap();
        assert_eq!(s.set(&c, b"k1", value(22, 1000)).unwrap_err(), Error::OutOfMemory, "a held value frees nothing");
        drop(held);
        s.set(&c, b"k1", value(22, 1000)).unwrap();

        let held = s.get(&c, b"k2").unwrap();
        assert_eq!(s.del(&c, b"k2").unwrap().value, Value::Int(1));
        let m = s.memory();
        assert_eq!((m.retained, used()), (1000, cap - key_overhead(b"k2")), "retained moves, it is not charged again");
        drop(held);
        assert_eq!(used(), cap - key_overhead(b"k2"), "released only by a reap");
        s.set(&c, b"k2", value(2, 1000)).unwrap();
        assert_eq!((used(), s.memory().retained), (cap, 0), "the refusal path reaped and retried");

        assert_eq!(s.incr(&c, b"n", 1).unwrap_err(), Error::OutOfMemory);
        assert_eq!(s.append(&c, b"k3", b"x").unwrap_err(), Error::OutOfMemory);
        let v4 = s.version(b"k4");
        assert_eq!(s.mset(&c, &[(b"k4", value(4, 1000)), (b"new", value(0, 1))]).unwrap_err(), Error::OutOfMemory);
        assert_eq!((s.version(b"k4"), s.peek(b"new"), s.peek(b"n")), (v4, None, None), "nothing applied");
        s.mset(&c, &[(b"k4", value(4, 1000)), (b"k5", value(5, 1000))]).unwrap();
        assert_eq!(used(), cap);

        assert_eq!(s.demote(b"k6"), Demote::Done);
        assert_eq!(used(), cap - 1000, "demoting an unheld value frees it");
        let fetches = s.stats().fetches;
        let r = s.get(&c, b"k6").unwrap();
        assert_eq!(used(), cap, "the read's bytes are charged");
        let other = Client::new(usize::MAX);
        assert_eq!(s.get(&other, b"k7").unwrap().value, Value::Bulk(value(7, 1000)), "hot reads need no memory");
        assert_eq!(s.demote(b"k8"), Demote::Done);
        s.set(&c, b"k8", value(8, 1000)).unwrap();
        assert_eq!(s.demote(b"k8"), Demote::Done);
        assert_eq!(s.stats().fetches, fetches + 1);
        drop(r);
        if promote == Promote::Always {
            assert_eq!(used(), cap - 1000, "the installed value stays charged as resident");
        } else {
            assert_eq!(used(), cap - 2000);
        }
        assert!(s.reply_budget().max_seen() <= cap);
        check_accounting(&s);
        assert_clean(&s);
    }
}

#[derive(Debug, Default)]
struct Run {
    cap: usize,
    max_seen: usize,
    max_sampled_used: usize,
    max_sampled_retained: usize,
    max_sampled_tier_reads: usize,
    heap_peak: usize,
    heap_peak_requested: usize,
    heap_end: usize,
    heap_end_requested: usize,
    map_bytes: u64,
    metadata: u64,
    store_end: usize,
    oom: u64,
    reply_limited: u64,
    cancelled: u64,
    orphaned_seen: usize,
}

/// Slow consumers hold replies (hot and cold) up to their client limit and
/// drop them late; writers overwrite and APPEND; a demoter makes values
/// cold; a reader of cold keys is cancelled mid-read. Returns the measured
/// peaks: the budget's view, sampled every millisecond, and the live heap
/// from the counting allocator, both relative to before the store existed.
fn slow_consumers(strict: bool, secs: f64) -> Run {
    const KEYS: usize = 2000;
    const LEN: usize = 1024;
    const CAP: usize = 3 << 20;
    let base = LIVE.load(SeqCst);
    let base_req = LIVE_REQ.load(SeqCst);
    let s = store(Config {
        max_memory: strict.then_some(CAP),
        reply_bytes_global: 1 << 20,
        shards: 16,
        ..Config::default()
    });
    let setup = Client::new(usize::MAX);
    for i in 0..KEYS {
        s.set(&setup, &key(i), value(i, LEN)).unwrap();
    }
    for i in (0..KEYS).step_by(2) {
        s.demote(&key(i));
    }
    PEAK.store(LIVE.load(SeqCst), SeqCst);
    PEAK_REQ.store(LIVE_REQ.load(SeqCst), SeqCst);
    let stop = AtomicBool::new(false);
    let max_used = AtomicUsize::new(0);
    let max_retained = AtomicUsize::new(0);
    let max_reads = AtomicUsize::new(0);
    let max_orphaned = AtomicUsize::new(0);
    let oom = AtomicU64::new(0);
    let gone = AtomicBool::new(false);
    let end = Instant::now() + Duration::from_secs_f64(secs);
    std::thread::scope(|t| {
        for id in 0..4u64 {
            let (s, stop) = (&s, &stop);
            t.spawn(move || {
                let c = Client::new(1 << 20);
                let mut held = VecDeque::new();
                let mut x = id + 1;
                while !stop.load(Relaxed) {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    let k = key((x >> 33) as usize % KEYS);
                    match s.get(&c, &k) {
                        Ok(r) => held.push_back(r),
                        // The slow consumer finally writes half its backlog.
                        Err(Error::ReplyLimit) => {
                            let n = held.len() / 2;
                            held.drain(..n);
                        }
                        Err(Error::Busy) => {}
                        Err(e) => panic!("{e:?}"),
                    }
                }
            });
        }
        for id in 0..2u64 {
            let (s, stop, oom) = (&s, &stop, &oom);
            t.spawn(move || {
                let c = Client::new(usize::MAX);
                let mut x = id + 99;
                while !stop.load(Relaxed) {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    let i = (x >> 33) as usize % KEYS;
                    let r = if x % 16 == 0 {
                        s.append(&c, &key(i), &[b'+'; 64])
                    } else {
                        s.set(&c, &key(i), value(i, LEN))
                    };
                    match r {
                        Ok(_) => {}
                        Err(Error::OutOfMemory) => {
                            oom.fetch_add(1, Relaxed);
                            std::thread::sleep(Duration::from_micros(50));
                        }
                        Err(Error::ReplyLimit | Error::Busy) => {}
                        Err(e) => panic!("{e:?}"),
                    }
                }
            });
        }
        {
            let (s, stop) = (&s, &stop);
            t.spawn(move || {
                let mut i = 0;
                while !stop.load(Relaxed) {
                    s.demote(&key(i % KEYS));
                    i += 7;
                }
            });
        }
        {
            let (s, stop, gone) = (&s, &stop, &gone);
            t.spawn(move || {
                let c = Client::new(usize::MAX);
                let mut i = 0;
                while !stop.load(Relaxed) {
                    gone.store(false, SeqCst);
                    let _ = s.run_cancellable(&c, Cmd::Get(&key(i % KEYS)), Some(gone));
                    i += 2;
                }
            });
            t.spawn(move || {
                while !stop.load(Relaxed) {
                    std::thread::sleep(Duration::from_micros(30));
                    gone.store(true, SeqCst);
                }
            });
        }
        while Instant::now() < end {
            let m = s.memory();
            let used = if strict { m.total } else { s.reply_budget().used() };
            max_used.fetch_max(used, Relaxed);
            max_retained.fetch_max(m.retained, Relaxed);
            max_reads.fetch_max(m.tier_reads, Relaxed);
            max_orphaned.fetch_max(s.tier_stats().io.orphaned, Relaxed);
            std::thread::sleep(Duration::from_millis(1));
        }
        stop.store(true, SeqCst);
    });
    assert!(s.wait_idle(Duration::from_secs(10)));
    s.reap_retained();
    let st = s.stats();
    let run = Run {
        cap: if strict { CAP } else { s.reply_budget().limit() },
        max_seen: s.reply_budget().max_seen(),
        max_sampled_used: max_used.into_inner(),
        max_sampled_retained: max_retained.into_inner(),
        max_sampled_tier_reads: max_reads.into_inner(),
        heap_peak: PEAK.load(SeqCst) - base,
        heap_peak_requested: PEAK_REQ.load(SeqCst) - base_req,
        heap_end: LIVE.load(SeqCst) - base,
        heap_end_requested: LIVE_REQ.load(SeqCst) - base_req,
        map_bytes: s.residency().map_bytes,
        metadata: s.memory().metadata,
        store_end: s.memory().total,
        oom: oom.into_inner(),
        reply_limited: st.reply_limited,
        cancelled: st.cancelled,
        orphaned_seen: max_orphaned.into_inner(),
    };
    if strict {
        check_accounting(&s);
    }
    assert_clean(&s);
    drop(s);
    run
}

#[test]
fn measured_peak_heap_under_slow_consumers_overwrites_cold_reads_and_cancellations() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let secs = std::env::var("TIERPOC_STRICT_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(1.0);
    for strict in [true, false] {
        let r = slow_consumers(strict, secs);
        let mib = |b: usize| b as f64 / (1 << 20) as f64;
        eprintln!(
            "[strict={strict}] cap {:.3} MiB ({}) | budget max_seen {:.3} | sampled max: budget used {:.3}, retained {:.3}, tier reads {:.3} | heap peak {:.3} (requested sizes {:.3}), heap at end {:.3} (requested {:.3}), store total at end {:.3} MiB | map slots {:.3} MiB, metadata estimate {:.3} MiB | OOM {} ReplyLimit {} cancelled {} orphans<= {}",
            mib(r.cap),
            if strict { "max_memory, everything" } else { "reply_bytes_global, non-resident only" },
            mib(r.max_seen),
            mib(r.max_sampled_used),
            mib(r.max_sampled_retained),
            mib(r.max_sampled_tier_reads),
            mib(r.heap_peak),
            mib(r.heap_peak_requested),
            mib(r.heap_end),
            mib(r.heap_end_requested),
            mib(r.store_end),
            mib(r.map_bytes as usize),
            mib(r.metadata as usize),
            r.oom,
            r.reply_limited,
            r.cancelled,
            r.orphaned_seen,
        );
        if strict {
            assert!(r.max_seen <= r.cap, "{r:?}");
            assert!(r.oom > 0, "the cap was never reached: {r:?}");
        }
    }
}
