//! A fixed pool of I/O threads doing positional reads and writes.
//!
//! Admission is all-or-nothing under one mutex: an operation gets an op
//! slot, its bytes and a buffer together, or `Busy` and nothing. Nothing
//! ever waits for admission, so exhausted slots, buffers and bytes cannot
//! deadlock. Admission (`try_admit`) comes before the caller reserves
//! anything else, such as file space, and an unused `Admit` gives its
//! permits back when dropped. Everything a submitted operation owns (buffer,
//! permits, the caller's `hold`, e.g. an extent ref) is released by the I/O
//! thread when the operation actually completes, never by a caller that
//! stopped waiting.
//!
//! Two different bounds:
//! - the caller's wait is bounded (`Wait`: cancel flag, deadline). Giving up
//!   abandons the result; the operation becomes an orphan (`IoStats::orphaned`).
//! - the operation itself is not: a blocking `pread`/`pwrite` cannot be
//!   cancelled. Orphans are bounded in number and bytes only by admission,
//!   since they keep their permits until they complete.
//!
//! The interface is submit-then-wait on a completion, so an io_uring
//! backend could replace the threads without changing callers.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::file::{read_full, write_full, SegFile};
use crate::reply::Charge;
use crate::tier::Wait;
use crate::{Bytes, Error};

#[derive(Clone, Debug)]
pub struct IoConfig {
    pub threads: usize,
    /// Operations admitted and not yet completed (queued or running).
    pub max_ops: usize,
    /// Bytes of those operations.
    pub max_bytes: usize,
    /// Buffers held by those operations.
    pub max_buffers: usize,
    /// Read every write back and compare before reporting success.
    pub verify_writes: bool,
}

impl Default for IoConfig {
    fn default() -> IoConfig {
        IoConfig {
            threads: 4,
            max_ops: 64,
            max_bytes: 8 << 20,
            max_buffers: 64,
            verify_writes: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoKind {
    Read,
    Write,
}

/// Runs on the I/O thread over the bytes read, e.g. to check and copy out
/// a record. Its result is the operation's result.
pub type Finish = Box<dyn FnOnce(&[u8]) -> Result<Bytes, Error> + Send>;
/// Anything the operation must keep alive until it completes.
pub type Hold = Box<dyn Send>;
/// Runs on the I/O thread once the result is published (or freed, if the
/// caller gave up) and the operation has released everything it held.
pub type OnDone = Box<dyn FnOnce() + Send>;

/// Gauges and counters. `live_*` are what operations really hold, counted
/// apart from admission, so a permit released too early shows up as
/// `max_live_* > limit`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoStats {
    pub reads: u64,
    pub writes: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub errors: u64,
    pub busy: u64,
    pub live_ops: usize,
    pub live_bytes: usize,
    pub live_bufs: usize,
    pub max_live_ops: usize,
    pub max_live_bytes: usize,
    pub max_live_bufs: usize,
    pub pooled_buffer_bytes: usize,
    /// Operations whose caller stopped waiting and that have not completed.
    pub orphaned: usize,
    /// Callers that stopped waiting, in total.
    pub abandoned: u64,
    /// Completed results the caller has not taken yet, and their bytes.
    pub results: usize,
    pub result_bytes: usize,
}

struct Job {
    file: Arc<dyn SegFile>,
    off: u64,
    kind: IoKind,
    len: usize,
    buf: Vec<u8>,
    finish: Option<Finish>,
    hold: Option<Hold>,
    on_done: Option<OnDone>,
    done: Arc<Done>,
}

#[derive(Default)]
struct Done {
    state: Mutex<DoneState>,
    cv: Condvar,
    /// Only `mut_reuse_buffer_early` sets this from the waiting side.
    buf_released: AtomicBool,
}

#[derive(Default)]
struct DoneState {
    result: Option<Result<Bytes, Error>>,
    /// The I/O and `finish` have returned; publication follows shortly.
    completed: bool,
    /// The caller stopped waiting before completion.
    abandoned: bool,
    /// The caller took the result or gave up.
    consumed: bool,
    /// Handed over by a caller that gave up: covers the result until the
    /// I/O thread drops it.
    charge: Option<Charge>,
}

#[derive(Default)]
struct State {
    queue: VecDeque<Job>,
    ops: usize,
    bytes: usize,
    bufs: usize,
    free: Vec<Vec<u8>>,
    shutdown: bool,
}

#[derive(Default)]
struct Gauges {
    live_ops: AtomicUsize,
    live_bytes: AtomicUsize,
    live_bufs: AtomicUsize,
    max_ops: AtomicUsize,
    max_bytes: AtomicUsize,
    max_bufs: AtomicUsize,
    reads: AtomicU64,
    writes: AtomicU64,
    read_bytes: AtomicU64,
    write_bytes: AtomicU64,
    errors: AtomicU64,
    busy: AtomicU64,
    orphaned: AtomicUsize,
    abandoned: AtomicU64,
    results: AtomicUsize,
    result_bytes: AtomicUsize,
}

struct Shared {
    cfg: IoConfig,
    state: Mutex<State>,
    work: Condvar,
    g: Gauges,
}

pub struct IoPool {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

/// Larger buffers are freed on return instead of kept in the pool.
const KEEP_CAPACITY: usize = 1 << 20;

impl IoPool {
    pub fn new(cfg: IoConfig) -> IoPool {
        assert!(cfg.threads >= 1 && cfg.max_ops >= 1 && cfg.max_buffers >= 1);
        let shared = Arc::new(Shared {
            cfg,
            state: Mutex::new(State::default()),
            work: Condvar::new(),
            g: Gauges::default(),
        });
        let threads = (0..shared.cfg.threads)
            .map(|i| {
                let s = shared.clone();
                std::thread::Builder::new()
                    .name(format!("tierpoc-io-{i}"))
                    .spawn(move || worker(&s))
                    .unwrap()
            })
            .collect();
        IoPool { shared, threads }
    }

    pub fn config(&self) -> &IoConfig {
        &self.shared.cfg
    }

    /// Buffers: at most `max_buffers`, each grown to at most twice the
    /// largest admitted length (`Vec` doubling); a verifying write also
    /// reads back into a second buffer on each thread.
    pub fn memory_bound(&self) -> usize {
        let c = &self.shared.cfg;
        let verify = if c.verify_writes { c.threads * c.max_bytes } else { 0 };
        c.max_buffers * 2 * c.max_bytes + verify
    }

    /// Admits and submits one operation; see `try_admit` and `Admit::submit`.
    #[allow(clippy::too_many_arguments)]
    pub fn try_submit(
        &self,
        file: Arc<dyn SegFile>,
        off: u64,
        kind: IoKind,
        len: usize,
        fill: impl FnOnce(&mut Vec<u8>),
        finish: Option<Finish>,
        hold: Option<Hold>,
    ) -> Result<Pending, Error> {
        Ok(self.try_admit(len)?.submit(file, off, kind, fill, finish, hold))
    }

    /// Takes an op slot, `len` bytes and a buffer, or fails with `Busy` (or
    /// `TooLarge` if it could never fit) having taken nothing.
    pub fn try_admit(&self, len: usize) -> Result<Admit, Error> {
        let s = &self.shared;
        if len > s.cfg.max_bytes {
            return Err(Error::TooLarge);
        }
        let buf = {
            let mut st = s.state.lock().unwrap();
            if st.shutdown || st.ops >= s.cfg.max_ops || st.bytes + len > s.cfg.max_bytes || st.bufs >= s.cfg.max_buffers {
                s.g.busy.fetch_add(1, Relaxed);
                return Err(Error::Busy);
            }
            st.ops += 1;
            st.bytes += len;
            st.bufs += 1;
            st.free.pop().unwrap_or_default()
        };
        bump(&s.g.live_ops, &s.g.max_ops, 1);
        bump(&s.g.live_bytes, &s.g.max_bytes, len);
        bump(&s.g.live_bufs, &s.g.max_bufs, 1);
        Ok(Admit {
            shared: s.clone(),
            len,
            buf: Some(buf),
        })
    }

    pub fn stats(&self) -> IoStats {
        let g = &self.shared.g;
        let pooled = self.shared.state.lock().unwrap().free.iter().map(|b| b.capacity()).sum();
        IoStats {
            reads: g.reads.load(Relaxed),
            writes: g.writes.load(Relaxed),
            read_bytes: g.read_bytes.load(Relaxed),
            write_bytes: g.write_bytes.load(Relaxed),
            errors: g.errors.load(Relaxed),
            busy: g.busy.load(Relaxed),
            live_ops: g.live_ops.load(Relaxed),
            live_bytes: g.live_bytes.load(Relaxed),
            live_bufs: g.live_bufs.load(Relaxed),
            max_live_ops: g.max_ops.load(Relaxed),
            max_live_bytes: g.max_bytes.load(Relaxed),
            max_live_bufs: g.max_bufs.load(Relaxed),
            pooled_buffer_bytes: pooled,
            orphaned: g.orphaned.load(Relaxed),
            abandoned: g.abandoned.load(Relaxed),
            results: g.results.load(Relaxed),
            result_bytes: g.result_bytes.load(Relaxed),
        }
    }

    /// Admission counters (ops, bytes, buffers) currently held.
    pub fn admitted(&self) -> (usize, usize, usize) {
        let st = self.shared.state.lock().unwrap();
        (st.ops, st.bytes, st.bufs)
    }
}

impl Drop for IoPool {
    fn drop(&mut self) {
        self.shared.state.lock().unwrap().shutdown = true;
        self.shared.work.notify_all();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

/// Permits taken by `try_admit`. Dropped without `submit`, it gives them
/// back: nothing was started.
pub struct Admit {
    shared: Arc<Shared>,
    len: usize,
    buf: Option<Vec<u8>>,
}

impl Admit {
    /// For a write, `fill` encodes the data into the pooled buffer on the
    /// caller's thread; it does no I/O.
    pub fn submit(
        self,
        file: Arc<dyn SegFile>,
        off: u64,
        kind: IoKind,
        fill: impl FnOnce(&mut Vec<u8>),
        finish: Option<Finish>,
        hold: Option<Hold>,
    ) -> Pending {
        self.submit_notify(file, off, kind, fill, finish, hold, None)
    }

    /// `submit`, plus `on_done`, so a caller can park instead of waiting.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_notify(
        mut self,
        file: Arc<dyn SegFile>,
        off: u64,
        kind: IoKind,
        fill: impl FnOnce(&mut Vec<u8>),
        finish: Option<Finish>,
        hold: Option<Hold>,
        on_done: Option<OnDone>,
    ) -> Pending {
        let s = self.shared.clone();
        let len = self.len;
        let mut buf = self.buf.take().unwrap();
        match kind {
            IoKind::Write => {
                fill(&mut buf);
                assert_eq!(buf.len(), len, "write buffer does not match its admitted length");
            }
            IoKind::Read => {
                buf.clear();
                buf.resize(len, 0);
            }
        }
        let done = Arc::new(Done::default());
        let job = Job {
            file,
            off,
            kind,
            len,
            buf,
            finish,
            hold,
            on_done,
            done: done.clone(),
        };
        {
            let mut st = s.state.lock().unwrap();
            if cfg!(feature = "mut_release_permit_early") {
                st.ops -= 1;
                st.bytes -= len;
            }
            st.queue.push_back(job);
        }
        s.work.notify_one();
        Pending {
            done,
            shared: s,
            len,
        }
    }
}

impl Drop for Admit {
    fn drop(&mut self) {
        let Some(buf) = self.buf.take() else {
            return;
        };
        let s = &self.shared;
        s.g.live_ops.fetch_sub(1, Relaxed);
        s.g.live_bytes.fetch_sub(self.len, Relaxed);
        s.g.live_bufs.fetch_sub(1, Relaxed);
        let mut st = s.state.lock().unwrap();
        st.ops -= 1;
        st.bytes -= self.len;
        st.bufs -= 1;
        st.free.push(buf);
    }
}

fn bump(live: &AtomicUsize, max: &AtomicUsize, n: usize) {
    let now = live.fetch_add(n, Relaxed) + n;
    max.fetch_max(now, Relaxed);
}

fn worker(s: &Shared) {
    loop {
        let mut job = {
            let mut st = s.state.lock().unwrap();
            loop {
                if let Some(j) = st.queue.pop_front() {
                    break j;
                }
                if st.shutdown {
                    return;
                }
                st = s.work.wait(st).unwrap();
            }
        };
        let res = run(s, &mut job);
        let Job { buf, hold, done, len, finish, on_done, .. } = job;
        drop(finish);
        let released_early = {
            let mut d = done.state.lock().unwrap();
            d.completed = true;
            if d.abandoned {
                s.g.orphaned.fetch_sub(1, Relaxed);
            }
            d.abandoned && cfg!(feature = "mut_release_permit_on_timeout")
        };
        drop(hold);
        s.g.live_ops.fetch_sub(1, Relaxed);
        s.g.live_bytes.fetch_sub(len, Relaxed);
        s.g.live_bufs.fetch_sub(1, Relaxed);
        {
            let mut st = s.state.lock().unwrap();
            if !cfg!(feature = "mut_release_permit_early") && !released_early {
                st.ops -= 1;
                st.bytes -= len;
            }
            if !done.buf_released.swap(true, Relaxed) {
                st.bufs -= 1;
            }
            if buf.capacity() <= KEEP_CAPACITY {
                st.free.push(buf);
            }
        }
        let mut d = done.state.lock().unwrap();
        if d.abandoned {
            // Nobody will take the result: free it, then the charge covering it.
            let charge = d.charge.take();
            drop(d);
            drop(res);
            drop(charge);
            if let Some(f) = on_done {
                f();
            }
            continue;
        }
        if let Ok(b) = &res {
            s.g.results.fetch_add(1, Relaxed);
            s.g.result_bytes.fetch_add(b.len(), Relaxed);
        }
        d.result = Some(res);
        drop(d);
        done.cv.notify_all();
        if let Some(f) = on_done {
            f();
        }
    }
}

fn run(s: &Shared, job: &mut Job) -> Result<Bytes, Error> {
    let file = &*job.file;
    let res = match job.kind {
        IoKind::Read => {
            s.g.reads.fetch_add(1, Relaxed);
            s.g.read_bytes.fetch_add(job.len as u64, Relaxed);
            read_full(file, &mut job.buf, job.off).and_then(|()| match job.finish.take() {
                Some(f) => f(&job.buf),
                None => Ok(job.buf[..].into()),
            })
        }
        IoKind::Write => {
            s.g.writes.fetch_add(1, Relaxed);
            s.g.write_bytes.fetch_add(job.len as u64, Relaxed);
            write_full(file, &job.buf, job.off).and_then(|()| {
                if !s.cfg.verify_writes {
                    return Ok(Bytes::from(Vec::new()));
                }
                let mut back = vec![0; job.len];
                read_full(file, &mut back, job.off)?;
                if back != job.buf {
                    return Err(Error::Corrupt);
                }
                Ok(Bytes::from(Vec::new()))
            })
        }
    };
    if res.is_err() {
        s.g.errors.fetch_add(1, Relaxed);
    }
    res
}

/// A submitted operation. Dropping it, or giving up in `wait`, abandons
/// only the result: the operation still runs and releases what it owns.
pub struct Pending {
    done: Arc<Done>,
    shared: Arc<Shared>,
    len: usize,
}

impl Pending {
    /// The result is published (or the caller already gave up).
    pub fn is_ready(&self) -> bool {
        let d = self.done.state.lock().unwrap();
        d.result.is_some() || d.consumed
    }

    pub fn wait(self, w: Wait) -> Result<Bytes, Error> {
        self.wait_charged(w, &mut None)
    }

    /// Waits for the result. If the caller gives up first, `charge` (which
    /// covers the result's memory) moves to the operation and is released
    /// only after the I/O thread has dropped the result.
    pub fn wait_charged(self, w: Wait, charge: &mut Option<Charge>) -> Result<Bytes, Error> {
        let mut d = self.done.state.lock().unwrap();
        loop {
            if let Some(res) = d.result.take() {
                d.consumed = true;
                if let Ok(b) = &res {
                    self.shared.g.results.fetch_sub(1, Relaxed);
                    self.shared.g.result_bytes.fetch_sub(b.len(), Relaxed);
                }
                return res;
            }
            let cancelled = w.cancel.is_some_and(|c| c.load(std::sync::atomic::Ordering::SeqCst));
            let now = Instant::now();
            // A completed operation publishes without further I/O, so wait for it.
            if !d.completed && (cancelled || w.deadline.is_some_and(|dl| now >= dl)) {
                if !cfg!(feature = "mut_cancel_releases_charge") {
                    d.charge = charge.take();
                }
                abandon(&self.shared.g, &mut d);
                drop(d);
                self.give_up();
                return Err(if cancelled { Error::Cancelled } else { Error::Timeout });
            }
            d = match (w.cancel, w.deadline) {
                (c, d_line) if d.completed || (c.is_none() && d_line.is_none()) => self.done.cv.wait(d).unwrap(),
                (c, d_line) => {
                    let mut t = if c.is_some() { Duration::from_millis(1) } else { Duration::from_secs(3600) };
                    if let Some(dl) = d_line {
                        t = t.min(dl - now);
                    }
                    self.done.cv.wait_timeout(d, t).unwrap().0
                }
            };
        }
    }

    fn give_up(&self) {
        if cfg!(feature = "mut_reuse_buffer_early") && !self.done.buf_released.swap(true, Relaxed) {
            self.shared.state.lock().unwrap().bufs -= 1;
        }
        if cfg!(feature = "mut_release_permit_on_timeout") {
            let mut st = self.shared.state.lock().unwrap();
            st.ops -= 1;
            st.bytes -= self.len;
        }
    }
}

fn abandon(g: &Gauges, d: &mut DoneState) {
    d.consumed = true;
    d.abandoned = true;
    g.orphaned.fetch_add(1, Relaxed);
    g.abandoned.fetch_add(1, Relaxed);
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut d = self.done.state.lock().unwrap();
        if d.consumed {
            return;
        }
        d.consumed = true;
        if let Some(res) = d.result.take() {
            if let Ok(b) = &res {
                self.shared.g.results.fetch_sub(1, Relaxed);
                self.shared.g.result_bytes.fetch_sub(b.len(), Relaxed);
            }
        } else if !d.completed {
            abandon(&self.shared.g, &mut d);
        } else {
            // Completed, not yet published: the I/O thread will drop it.
            d.abandoned = true;
        }
    }
}
