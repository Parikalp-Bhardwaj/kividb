//! The cold tier behind one trait, with two backends: `MemTier` (in memory,
//! used by Loom and deterministic tests) and `disk::DiskTier` (segment
//! files). Both keep the same extent table and refcount rules.
//!
//! Ownership of an extent's refs (DESIGN-NOTES.md, "Extent lifetime"):
//! - `write` returns an extent with one ref, owned by the demoter, and only
//!   once the whole record is stored.
//! - A successful demotion moves that ref to the index (`Cold`); a failed
//!   one releases it.
//! - The index keeps its ref while it names the extent, as `Cold` or as the
//!   clean copy of a hot value; overwrite, DEL and promotion without a clean
//!   copy release it, always under the shard write lock.
//! - A pre-check that sees `Cold` takes a reader ref under the shard read
//!   lock and releases it after the read. A disk read also takes a ref for
//!   the I/O operation itself, released when that operation completes.
//! - An extent id is freed and may be reused only at zero refs. Disk bytes
//!   are never reused (append-only segments, no GC yet).
//!
//! Lock order: shard lock, then the tier's table mutex. Never the reverse.

use std::time::Instant;

use crate::reply::Charge;
use crate::sync::{AtomicBool, Mutex};
use crate::{Bytes, Error};

pub type ExtentId = u32;

/// How long a caller waits for its I/O: a bound on the client's wait, not on
/// the I/O. The operation itself is never cancelled and keeps what it owns
/// until the OS returns.
#[derive(Clone, Copy, Default)]
pub struct Wait<'a> {
    pub cancel: Option<&'a AtomicBool>,
    pub deadline: Option<Instant>,
}

pub trait Tier: Send + Sync {
    /// D2. Stores one record and returns its extent with one ref, only
    /// after the whole record is written.
    fn write(&self, key: &[u8], ver: u64, value: &[u8]) -> Result<ExtentId, Error>;
    fn add_ref(&self, id: ExtentId);
    fn release(&self, id: ExtentId);
    /// The `mut_free_on_del` bug: the index frees the extent outright.
    fn free_now(&self, id: ExtentId);
    /// Reads the record and checks it is exactly (`key`, `ver`). `charge`
    /// covers the bytes read; if the wait ends before the read does, the
    /// tier takes it and keeps it until the result is dropped.
    fn read(&self, id: ExtentId, key: &[u8], ver: u64, wait: Wait, charge: &mut Option<Charge>) -> Result<Bytes, Error>;
    /// Test helper: the value bytes, checked against the record's own header.
    fn peek(&self, id: ExtentId) -> Option<Bytes>;
    /// (extent id, refs) of every live extent.
    fn live_refs(&self) -> Vec<(ExtentId, u32)>;
    fn stats(&self) -> TierStats;
    /// Test helper: XOR one byte of a stored record. False if unsupported.
    fn corrupt(&self, _id: ExtentId, _at: usize, _xor: u8) -> bool {
        false
    }
    /// Operations still holding buffers or refs, e.g. after a cancelled wait.
    fn busy_ops(&self) -> usize {
        0
    }
    /// Starts a checked read like `read` without waiting for it; `on_done`
    /// runs on the I/O thread once the result can be taken without blocking.
    #[cfg(not(loom))]
    fn start_read(&self, _id: ExtentId, _key: &[u8], _ver: u64, _on_done: crate::io::OnDone) -> Result<crate::io::Pending, Error> {
        Err(Error::Busy)
    }
    /// The most heap the tier's I/O machinery can hold at once (buffers),
    /// whatever the commands do. Records of `MemTier` are not counted.
    fn memory_bound(&self) -> usize {
        0
    }
}

#[derive(Clone, Debug, Default)]
pub struct TierStats {
    pub writes: u64,
    pub reads: u64,
    pub live_extents: u64,
    pub live_bytes: u64,
    /// Record bytes no extent names any more, plus failed writes and
    /// segment tails too short for the next record. Reclaimed only by GC,
    /// which does not exist yet.
    pub garbage_bytes: u64,
    pub segments: u64,
    pub segment_bytes: u64,
    /// Heap bytes of the extent table (one slot per extent id ever live).
    pub table_bytes: u64,
    pub write_errors: u64,
    pub read_errors: u64,
    pub disk_full: u64,
    #[cfg(not(loom))]
    pub io: crate::io::IoStats,
    #[cfg(not(loom))]
    pub faults: crate::file::FaultCounts,
    pub files: Vec<std::path::PathBuf>,
}

/// Extent ids with refcounts. Freed ids are reused first, so a stale id
/// names a different record and is caught by the key and version check.
pub struct ExtentTable<M> {
    slots: Vec<Option<(M, u32)>>,
    free: Vec<ExtentId>,
}

impl<M> Default for ExtentTable<M> {
    fn default() -> Self {
        ExtentTable {
            slots: Vec::new(),
            free: Vec::new(),
        }
    }
}

impl<M> ExtentTable<M> {
    pub fn insert(&mut self, meta: M) -> ExtentId {
        match self.free.pop() {
            Some(id) => {
                self.slots[id as usize] = Some((meta, 1));
                id
            }
            None => {
                self.slots.push(Some((meta, 1)));
                (self.slots.len() - 1) as ExtentId
            }
        }
    }

    pub fn get(&self, id: ExtentId) -> Option<&M> {
        self.slots.get(id as usize)?.as_ref().map(|(m, _)| m)
    }

    pub fn add_ref(&mut self, id: ExtentId) -> bool {
        match self.slots.get_mut(id as usize).and_then(|s| s.as_mut()) {
            Some((_, refs)) => {
                *refs += 1;
                true
            }
            None => false,
        }
    }

    /// The metadata, if this was the last ref.
    pub fn release(&mut self, id: ExtentId) -> Option<M> {
        let Some((_, refs)) = self.slots.get_mut(id as usize).and_then(|s| s.as_mut()) else {
            assert!(cfg!(feature = "mut_free_on_del"), "release of a freed extent");
            return None;
        };
        *refs -= 1;
        if *refs > 0 {
            return None;
        }
        self.free.push(id);
        self.slots[id as usize].take().map(|(m, _)| m)
    }

    pub fn free_now(&mut self, id: ExtentId) -> Option<M> {
        let m = self.slots.get_mut(id as usize)?.take()?;
        self.free.push(id);
        Some(m.0)
    }

    pub fn live_refs(&self) -> Vec<(ExtentId, u32)> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().map(|(_, r)| (i as ExtentId, *r)))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    pub fn heap_bytes(&self) -> usize {
        self.slots.capacity() * std::mem::size_of::<Option<(M, u32)>>() + self.free.capacity() * 4
    }

    pub fn iter(&self) -> impl Iterator<Item = &M> {
        self.slots.iter().flatten().map(|(m, _)| m)
    }
}

struct MemRecord {
    key: Box<[u8]>,
    ver: u64,
    bytes: Bytes,
}

#[derive(Default)]
struct MemInner {
    table: ExtentTable<MemRecord>,
    writes: u64,
    reads: u64,
    garbage: u64,
}

/// In-memory stand-in for the segment store, under one mutex.
#[derive(Default)]
pub struct MemTier {
    inner: Mutex<MemInner>,
}

impl Tier for MemTier {
    fn write(&self, key: &[u8], ver: u64, value: &[u8]) -> Result<ExtentId, Error> {
        let mut s = self.inner.lock().unwrap();
        s.writes += 1;
        Ok(s.table.insert(MemRecord {
            key: key.into(),
            ver,
            bytes: value.into(),
        }))
    }

    fn add_ref(&self, id: ExtentId) {
        let ok = self.inner.lock().unwrap().table.add_ref(id);
        assert!(ok, "add_ref on a freed extent");
    }

    fn release(&self, id: ExtentId) {
        let mut s = self.inner.lock().unwrap();
        if let Some(r) = s.table.release(id) {
            s.garbage += r.bytes.len() as u64;
        }
    }

    fn free_now(&self, id: ExtentId) {
        self.inner.lock().unwrap().table.free_now(id);
    }

    fn read(&self, id: ExtentId, key: &[u8], ver: u64, _wait: Wait, _charge: &mut Option<Charge>) -> Result<Bytes, Error> {
        let mut s = self.inner.lock().unwrap();
        s.reads += 1;
        match s.table.get(id) {
            // A copy, like a disk read: sharing the record's allocation would
            // make a demoted value look held by a reader (`ShardMap::retire`).
            Some(r) if *r.key == *key && r.ver == ver => Ok(r.bytes[..].into()),
            _ => Err(Error::Corrupt),
        }
    }

    fn peek(&self, id: ExtentId) -> Option<Bytes> {
        self.inner.lock().unwrap().table.get(id).map(|r| r.bytes.clone())
    }

    fn live_refs(&self) -> Vec<(ExtentId, u32)> {
        self.inner.lock().unwrap().table.live_refs()
    }

    fn stats(&self) -> TierStats {
        let s = self.inner.lock().unwrap();
        TierStats {
            writes: s.writes,
            reads: s.reads,
            live_extents: s.table.len() as u64,
            live_bytes: s.table.iter().map(|r| r.bytes.len() as u64).sum(),
            garbage_bytes: s.garbage,
            table_bytes: s.table.heap_bytes() as u64,
            ..TierStats::default()
        }
    }
}
