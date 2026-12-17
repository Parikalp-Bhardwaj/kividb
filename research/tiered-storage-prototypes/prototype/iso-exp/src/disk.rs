//! The disk backend: append-only, immutable segment files.
//!
//! A write first takes its I/O admission, then reserves an offset under the
//! allocator mutex, so a `Busy` pool never consumes file space. The record
//! becomes an extent (visible to the demoter's D4, and so to readers) only
//! after the I/O thread reports the whole record written. A write that fails
//! or whose wait times out (`write_timeout`) leaves its range as garbage: the
//! range is never reused, so an orphaned write still in flight cannot
//! overwrite a newer record. Segment files are
//! never deleted or reused while the store lives: there is no GC yet, so
//! segments accumulate up to `max_disk` and then demotion fails with
//! `DiskFull`. Not durable: no fsync, no recovery; the files are removed
//! when the store is dropped.
//!
//! Locks: the allocator mutex may be held across creating a segment file
//! (demoter only). The extent table mutex is never held across I/O, so a
//! shard-lock holder that releases an extent never waits for the disk.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock};

use crate::file::{FaultPlan, FaultyFile, Faults, SegFile};
use crate::io::{Finish, IoConfig, IoKind, IoPool, OnDone, Pending};
use crate::reply::Charge;
use crate::record::{self, record_len};
use crate::tier::{ExtentId, ExtentTable, Tier, TierStats, Wait};
use crate::{Bytes, Error};

#[derive(Clone, Debug)]
pub struct DiskConfig {
    pub dir: PathBuf,
    pub segment_size: u64,
    /// Bytes of segment space the tier may create, counted per segment.
    pub max_disk: u64,
    pub io: IoConfig,
    /// (seed, faults): wrap every segment file in a `FaultyFile`.
    pub faults: Option<(u64, Faults)>,
    /// How long the demoter waits for a write. Bounds the wait only: the
    /// write itself runs until the OS returns.
    pub write_timeout: Option<std::time::Duration>,
    /// macOS: `F_NOCACHE` on every segment file. Fewer reads come from the
    /// unified buffer cache, but it is not O_DIRECT. Ignored elsewhere.
    pub nocache: bool,
}

impl DiskConfig {
    pub fn new(dir: impl Into<PathBuf>) -> DiskConfig {
        DiskConfig {
            dir: dir.into(),
            segment_size: 64 << 20,
            max_disk: 1 << 30,
            io: IoConfig::default(),
            faults: None,
            write_timeout: None,
            nocache: false,
        }
    }
}

#[derive(Clone, Copy)]
struct Loc {
    seg: u32,
    off: u64,
    len: u32,
}

#[derive(Default)]
struct Table {
    extents: ExtentTable<Loc>,
    live_bytes: u64,
    garbage: u64,
}

#[derive(Default)]
struct Alloc {
    segs: u32,
    end: u64,
}

struct DiskInner {
    cfg: DiskConfig,
    max_segs: u64,
    files: RwLock<Vec<Arc<dyn SegFile>>>,
    alloc: Mutex<Alloc>,
    table: Mutex<Table>,
    plan: Option<Arc<FaultPlan>>,
    write_errors: AtomicU64,
    read_errors: AtomicU64,
    disk_full: AtomicU64,
}

pub struct DiskTier {
    // Dropped first: joining the I/O threads drops every operation's hold.
    pool: IoPool,
    inner: Arc<DiskInner>,
}

/// The ref a read operation holds on its extent until it completes.
struct OpRef {
    inner: Arc<DiskInner>,
    id: ExtentId,
}

impl Drop for OpRef {
    fn drop(&mut self) {
        self.inner.release(self.id);
    }
}

impl DiskTier {
    pub fn new(cfg: DiskConfig) -> std::io::Result<DiskTier> {
        assert!(cfg.segment_size >= 4096 && cfg.max_disk >= cfg.segment_size);
        std::fs::create_dir_all(&cfg.dir)?;
        let plan = cfg.faults.map(|(seed, f)| FaultPlan::new(seed, f));
        Ok(DiskTier {
            pool: IoPool::new(cfg.io.clone()),
            inner: Arc::new(DiskInner {
                max_segs: cfg.max_disk / cfg.segment_size,
                cfg,
                files: RwLock::new(Vec::new()),
                alloc: Mutex::new(Alloc::default()),
                table: Mutex::new(Table::default()),
                plan,
                write_errors: AtomicU64::new(0),
                read_errors: AtomicU64::new(0),
                disk_full: AtomicU64::new(0),
            }),
        })
    }

    pub fn fault_plan(&self) -> Option<Arc<FaultPlan>> {
        self.inner.plan.clone()
    }

    fn submit_read(&self, id: ExtentId, finish: Finish, wait: Wait, charge: &mut Option<Charge>) -> Result<Bytes, Error> {
        let loc = {
            let mut t = self.inner.table.lock().unwrap();
            let Some(loc) = t.extents.get(id).copied() else {
                return Err(Error::Corrupt);
            };
            t.extents.add_ref(id);
            loc
        };
        let hold = OpRef {
            inner: self.inner.clone(),
            id,
        };
        let file = self.inner.file(loc.seg);
        let res = self
            .pool
            .try_submit(file, loc.off, IoKind::Read, loc.len as usize, |_| {}, Some(finish), Some(Box::new(hold)))
            .and_then(|p| p.wait_charged(wait, charge));
        if matches!(res, Err(Error::Corrupt | Error::Io)) {
            self.inner.read_errors.fetch_add(1, Relaxed);
        }
        res
    }
}

impl DiskInner {
    fn path(&self, seg: u32) -> PathBuf {
        self.cfg.dir.join(format!("seg-{seg:06}.dat"))
    }

    fn file(&self, seg: u32) -> Arc<dyn SegFile> {
        self.files.read().unwrap()[seg as usize].clone()
    }

    /// Reserves `len` bytes at the end of the open segment, opening a new
    /// one when it does not fit.
    fn alloc(&self, len: u64) -> Result<(u32, u64), Error> {
        let mut a = self.alloc.lock().unwrap();
        if a.segs > 0 && a.end + len <= self.cfg.segment_size {
            let off = a.end;
            a.end += len;
            return Ok((a.segs - 1, off));
        }
        if a.segs as u64 >= self.max_segs {
            self.disk_full.fetch_add(1, Relaxed);
            return Err(Error::DiskFull);
        }
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(self.path(a.segs))
            .map_err(|e| crate::file::io_error(&e))?;
        if self.cfg.nocache {
            crate::file::set_nocache(&f).map_err(|e| crate::file::io_error(&e))?;
        }
        let f: Arc<dyn SegFile> = match &self.plan {
            Some(p) => Arc::new(FaultyFile::new(f, p.clone())),
            None => Arc::new(f),
        };
        self.files.write().unwrap().push(f);
        if a.segs > 0 {
            self.table.lock().unwrap().garbage += self.cfg.segment_size - a.end;
        }
        a.segs += 1;
        a.end = len;
        Ok((a.segs - 1, 0))
    }

    fn publish(&self, seg: u32, off: u64, len: usize) -> ExtentId {
        let mut t = self.table.lock().unwrap();
        t.live_bytes += len as u64;
        t.extents.insert(Loc {
            seg,
            off,
            len: len as u32,
        })
    }

    fn lost(&self, len: usize) {
        self.table.lock().unwrap().garbage += len as u64;
    }

    /// Only `mut_reuse_abandoned_range`: hands a range whose write may still
    /// be in flight back to the allocator.
    fn roll_back(&self, seg: u32, off: u64, len: usize) {
        let mut a = self.alloc.lock().unwrap();
        if a.segs == seg + 1 && a.end == off + len as u64 {
            a.end = off;
        }
    }

    fn release(&self, id: ExtentId) {
        let mut t = self.table.lock().unwrap();
        if let Some(loc) = t.extents.release(id) {
            t.live_bytes -= loc.len as u64;
            t.garbage += loc.len as u64;
        }
    }
}

impl Drop for DiskInner {
    fn drop(&mut self) {
        for seg in 0..self.alloc.get_mut().unwrap().segs {
            let _ = std::fs::remove_file(self.path(seg));
        }
    }
}

impl Tier for DiskTier {
    fn write(&self, key: &[u8], ver: u64, value: &[u8]) -> Result<ExtentId, Error> {
        let len = record_len(key.len(), value.len());
        if key.len() > u16::MAX as usize
            || value.len() > u32::MAX as usize
            || len as u64 > self.inner.cfg.segment_size
            || len > self.pool.config().max_bytes
        {
            return Err(Error::TooLarge);
        }
        let (admit, seg, off) = if cfg!(feature = "mut_reserve_before_admission") {
            let (seg, off) = self.inner.alloc(len as u64)?;
            match self.pool.try_admit(len) {
                Ok(a) => (a, seg, off),
                Err(e) => {
                    self.inner.lost(len);
                    return Err(e);
                }
            }
        } else {
            let admit = self.pool.try_admit(len)?;
            let (seg, off) = self.inner.alloc(len as u64)?;
            (admit, seg, off)
        };
        let file = self.inner.file(seg);
        let pending = admit.submit(file, off, IoKind::Write, |b| record::encode(b, key, ver, value), None, None);
        let wait = Wait {
            cancel: None,
            deadline: self.inner.cfg.write_timeout.map(|t| std::time::Instant::now() + t),
        };
        let res = if cfg!(feature = "mut_publish_before_write") {
            Ok(Bytes::from(Vec::new()))
        } else {
            pending.wait(wait)
        };
        match res {
            Ok(_) => Ok(self.inner.publish(seg, off, len)),
            Err(e) => {
                if e != Error::Timeout {
                    self.inner.write_errors.fetch_add(1, Relaxed);
                } else if cfg!(feature = "mut_reuse_abandoned_range") {
                    self.inner.roll_back(seg, off, len);
                    return Err(e);
                }
                self.inner.lost(len);
                Err(e)
            }
        }
    }

    fn add_ref(&self, id: ExtentId) {
        let ok = self.inner.table.lock().unwrap().extents.add_ref(id);
        assert!(ok, "add_ref on a freed extent");
    }

    fn release(&self, id: ExtentId) {
        self.inner.release(id);
    }

    fn free_now(&self, id: ExtentId) {
        let mut t = self.inner.table.lock().unwrap();
        if let Some(loc) = t.extents.free_now(id) {
            t.live_bytes -= loc.len as u64;
            t.garbage += loc.len as u64;
        }
    }

    fn read(&self, id: ExtentId, key: &[u8], ver: u64, wait: Wait, charge: &mut Option<Charge>) -> Result<Bytes, Error> {
        let key = key.to_vec();
        self.submit_read(id, Box::new(move |rec| record::decode(rec, &key, ver).map(Bytes::from)), wait, charge)
    }

    fn peek(&self, id: ExtentId) -> Option<Bytes> {
        let finish = Box::new(|rec: &[u8]| record::parse(rec).map(|r| Bytes::from(r.value)));
        self.submit_read(id, finish, Wait::default(), &mut None).ok()
    }

    fn live_refs(&self) -> Vec<(ExtentId, u32)> {
        self.inner.table.lock().unwrap().extents.live_refs()
    }

    fn stats(&self) -> TierStats {
        let io = self.pool.stats();
        let (segs, end) = {
            let a = self.inner.alloc.lock().unwrap();
            (a.segs as u64, a.end)
        };
        let t = self.inner.table.lock().unwrap();
        TierStats {
            writes: io.writes,
            reads: io.reads,
            live_extents: t.extents.len() as u64,
            live_bytes: t.live_bytes,
            garbage_bytes: t.garbage,
            segments: segs,
            segment_bytes: if segs == 0 { 0 } else { (segs - 1) * self.inner.cfg.segment_size + end },
            table_bytes: t.extents.heap_bytes() as u64,
            write_errors: self.inner.write_errors.load(Relaxed),
            read_errors: self.inner.read_errors.load(Relaxed),
            disk_full: self.inner.disk_full.load(Relaxed),
            io,
            faults: self.inner.plan.as_ref().map(|p| p.counts()).unwrap_or_default(),
            files: (0..segs as u32).map(|s| self.inner.path(s)).collect(),
        }
    }

    fn corrupt(&self, id: ExtentId, at: usize, xor: u8) -> bool {
        let Some(loc) = self.inner.table.lock().unwrap().extents.get(id).copied() else {
            return false;
        };
        let Ok(f) = OpenOptions::new().read(true).write(true).open(self.inner.path(loc.seg)) else {
            return false;
        };
        let pos = loc.off + at.min(loc.len as usize - 1) as u64;
        let mut b = [0u8];
        corrupt_byte(&f, pos, &mut b, xor).is_ok()
    }

    fn busy_ops(&self) -> usize {
        self.pool.stats().live_ops
    }

    fn start_read(&self, id: ExtentId, key: &[u8], ver: u64, on_done: OnDone) -> Result<Pending, Error> {
        let key = key.to_vec();
        let finish: Finish = Box::new(move |rec| record::decode(rec, &key, ver).map(Bytes::from));
        let loc = {
            let mut t = self.inner.table.lock().unwrap();
            let Some(loc) = t.extents.get(id).copied() else {
                return Err(Error::Corrupt);
            };
            t.extents.add_ref(id);
            loc
        };
        let hold = OpRef {
            inner: self.inner.clone(),
            id,
        };
        // On Busy the admission and `hold` are dropped here, releasing the op's ref.
        let admit = self.pool.try_admit(loc.len as usize)?;
        let file = self.inner.file(loc.seg);
        Ok(admit.submit_notify(file, loc.off, IoKind::Read, |_| {}, Some(finish), Some(Box::new(hold)), Some(on_done)))
    }

    fn memory_bound(&self) -> usize {
        self.pool.memory_bound()
    }
}

fn corrupt_byte(f: &File, pos: u64, b: &mut [u8; 1], xor: u8) -> std::io::Result<()> {
    f.read_exact_at(b, pos)?;
    b[0] ^= xor;
    f.write_all_at(b, pos)
}
