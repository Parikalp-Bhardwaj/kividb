//! Positional file I/O for segment files, and a fault-injecting wrapper.
//!
//! `read_full` and `write_full` loop over short transfers and retry EINTR
//! themselves, so a backend that returns either is handled the same way
//! whether it is the kernel or `FaultyFile`.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::Error;

pub trait SegFile: Send + Sync {
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize>;
    fn write_at(&self, buf: &[u8], off: u64) -> io::Result<usize>;
}

impl SegFile for File {
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        FileExt::read_at(self, buf, off)
    }

    fn write_at(&self, buf: &[u8], off: u64) -> io::Result<usize> {
        FileExt::write_at(self, buf, off)
    }
}

#[cfg(target_os = "macos")]
pub fn set_nocache(f: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    const F_NOCACHE: i32 = 48;
    extern "C" {
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }
    // SAFETY: plain fcntl on a descriptor this File owns.
    if unsafe { fcntl(f.as_raw_fd(), F_NOCACHE, 1) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
pub fn set_nocache(_f: &File) -> io::Result<()> {
    Ok(())
}

pub fn io_error(e: &io::Error) -> Error {
    if e.kind() == io::ErrorKind::StorageFull {
        Error::DiskFull
    } else {
        Error::Io
    }
}

/// Reads exactly `buf.len()` bytes. End of file first means the record is
/// not all there, which is `Corrupt`.
pub fn read_full(f: &dyn SegFile, mut buf: &mut [u8], mut off: u64) -> Result<(), Error> {
    while !buf.is_empty() {
        match f.read_at(buf, off) {
            Ok(0) => return Err(Error::Corrupt),
            Ok(n) => {
                buf = &mut buf[n..];
                off += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io_error(&e)),
        }
    }
    Ok(())
}

pub fn write_full(f: &dyn SegFile, mut buf: &[u8], mut off: u64) -> Result<(), Error> {
    while !buf.is_empty() {
        match f.write_at(buf, off) {
            Ok(0) => return Err(Error::Io),
            Ok(n) => {
                buf = &buf[n..];
                off += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io_error(&e)),
        }
    }
    Ok(())
}

/// Fault rates in percent of calls, drawn from one seeded generator per
/// plan. With one I/O thread the sequence of faults is fixed by the seed.
#[derive(Clone, Copy, Debug, Default)]
pub struct Faults {
    /// Transfer only part of the request.
    pub short_pct: u32,
    pub eintr_pct: u32,
    pub read_eio_pct: u32,
    pub write_eio_pct: u32,
    /// Flip one bit of the data returned by a read.
    pub flip_pct: u32,
    /// ENOSPC once this many bytes have been written through the plan; the
    /// write that crosses the limit is cut short first.
    pub write_limit: Option<u64>,
    /// Sleep before every call, to widen race windows.
    pub delay: Duration,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultCounts {
    pub calls: u64,
    pub short: u64,
    pub eintr: u64,
    pub eio: u64,
    pub enospc: u64,
    pub flips: u64,
}

struct PlanState {
    rng: u64,
    faults: Faults,
    written: u64,
    counts: FaultCounts,
}

/// Holds file calls of the chosen kinds until the test lets them through,
/// so a completion happens exactly when the test says.
#[derive(Default)]
struct Gate {
    reads: bool,
    writes: bool,
    passes: u64,
    waiting: usize,
}

pub struct FaultPlan {
    state: Mutex<PlanState>,
    gate: Mutex<Gate>,
    gate_cv: Condvar,
}

impl FaultPlan {
    pub fn new(seed: u64, faults: Faults) -> Arc<FaultPlan> {
        Arc::new(FaultPlan {
            state: Mutex::new(PlanState {
                rng: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
                faults,
                written: 0,
                counts: FaultCounts::default(),
            }),
            gate: Mutex::new(Gate::default()),
            gate_cv: Condvar::new(),
        })
    }

    pub fn close_gate(&self, reads: bool, writes: bool) {
        let mut g = self.gate.lock().unwrap();
        g.reads = reads;
        g.writes = writes;
        self.gate_cv.notify_all();
    }

    pub fn open_gate(&self) {
        self.close_gate(false, false);
    }

    /// Lets `n` held or future gated calls through.
    pub fn pass(&self, n: u64) {
        self.gate.lock().unwrap().passes += n;
        self.gate_cv.notify_all();
    }

    /// Waits until `n` calls are held at the gate. False on timeout.
    pub fn wait_gated(&self, n: usize, timeout: Duration) -> bool {
        let end = Instant::now() + timeout;
        let mut g = self.gate.lock().unwrap();
        while g.waiting < n {
            let now = Instant::now();
            if now >= end {
                return false;
            }
            g = self.gate_cv.wait_timeout(g, end - now).unwrap().0;
        }
        true
    }

    pub fn gated(&self) -> usize {
        self.gate.lock().unwrap().waiting
    }

    fn through_gate(&self, write: bool) {
        let mut g = self.gate.lock().unwrap();
        if !(if write { g.writes } else { g.reads }) {
            return;
        }
        g.waiting += 1;
        self.gate_cv.notify_all();
        while (if write { g.writes } else { g.reads }) && g.passes == 0 {
            g = self.gate_cv.wait(g).unwrap();
        }
        if g.passes > 0 && (if write { g.writes } else { g.reads }) {
            g.passes -= 1;
        }
        g.waiting -= 1;
        self.gate_cv.notify_all();
    }

    pub fn set(&self, faults: Faults) {
        self.state.lock().unwrap().faults = faults;
    }

    pub fn counts(&self) -> FaultCounts {
        self.state.lock().unwrap().counts
    }
}

enum Act {
    Pass,
    Short(usize),
    Eintr,
    Eio,
    Enospc,
    Flip(usize),
}

impl PlanState {
    fn next(&mut self) -> u64 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    fn roll(&mut self, pct: u32) -> bool {
        pct > 0 && self.next() % 100 < pct as u64
    }

    fn decide(&mut self, len: usize, write: bool) -> Act {
        self.counts.calls += 1;
        let f = self.faults;
        if self.roll(f.eintr_pct) {
            self.counts.eintr += 1;
            return Act::Eintr;
        }
        if self.roll(if write { f.write_eio_pct } else { f.read_eio_pct }) {
            self.counts.eio += 1;
            return Act::Eio;
        }
        if let Some(lim) = f.write_limit.filter(|&lim| write && self.written + len as u64 > lim) {
            // Like a filling device: what still fits is written, then ENOSPC.
            if self.written < lim {
                self.counts.short += 1;
                return Act::Short((lim - self.written) as usize);
            }
            self.counts.enospc += 1;
            return Act::Enospc;
        }
        if len > 1 && self.roll(f.short_pct) {
            self.counts.short += 1;
            return Act::Short(1 + (self.next() % (len as u64 - 1)) as usize);
        }
        if !write && len > 0 && self.roll(f.flip_pct) {
            self.counts.flips += 1;
            return Act::Flip((self.next() % (len as u64 * 8)) as usize);
        }
        Act::Pass
    }
}

pub struct FaultyFile {
    inner: File,
    plan: Arc<FaultPlan>,
}

impl FaultyFile {
    pub fn new(inner: File, plan: Arc<FaultPlan>) -> FaultyFile {
        FaultyFile { inner, plan }
    }

    fn act(&self, len: usize, write: bool) -> Act {
        self.plan.through_gate(write);
        let (act, delay) = {
            let mut s = self.plan.state.lock().unwrap();
            (s.decide(len, write), s.faults.delay)
        };
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        act
    }
}

impl SegFile for FaultyFile {
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        match self.act(buf.len(), false) {
            Act::Eintr => Err(io::ErrorKind::Interrupted.into()),
            Act::Eio | Act::Enospc => Err(io::Error::other("injected EIO")),
            Act::Short(n) => FileExt::read_at(&self.inner, &mut buf[..n], off),
            Act::Flip(bit) => {
                let n = FileExt::read_at(&self.inner, buf, off)?;
                if bit / 8 < n {
                    buf[bit / 8] ^= 1 << (bit % 8);
                }
                Ok(n)
            }
            Act::Pass => FileExt::read_at(&self.inner, buf, off),
        }
    }

    fn write_at(&self, buf: &[u8], off: u64) -> io::Result<usize> {
        let n = match self.act(buf.len(), true) {
            Act::Eintr => return Err(io::ErrorKind::Interrupted.into()),
            Act::Eio | Act::Flip(_) => return Err(io::Error::other("injected EIO")),
            Act::Enospc => return Err(io::Error::from(io::ErrorKind::StorageFull)),
            Act::Short(n) => FileExt::write_at(&self.inner, &buf[..n], off)?,
            Act::Pass => FileExt::write_at(&self.inner, buf, off)?,
        };
        self.plan.state.lock().unwrap().written += n as u64;
        Ok(n)
    }
}
