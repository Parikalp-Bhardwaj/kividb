//! Immutable extents with refcounted ids, in memory or in one file
//! (`pwrite`/`pread` through `FileExt`), each checked by CRC32C.
//!
//! Record (little-endian):
//!
//! ```text
//! 0   u32  magic "KNR1"
//! 4   u32  extent id
//! 8   u32  generation of that id
//! 12  u16  key length k     (diagnostics only; never checked by default)
//! 14  u32  value length v
//! 18  k    key bytes        (the key at demotion; RENAME/COPY do not rewrite it)
//! ..  v    value bytes
//! ..  u32  CRC32C of everything before it
//! ```
//!
//! An id is reused only at zero refs, and its generation grows when it is
//! freed. A reader checks `(id, generation)` captured under the shard lock,
//! so a stale locator reads `Corrupt`, never another value.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};

use crate::count::paused;
use crate::sync::{Mutex, lock};

pub type ExtentId = u32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Io,
    Corrupt,
    /// A pin forbids the change; try again later.
    Busy,
    /// An RMW captured more times than its bound.
    Unbounded,
    ReplyLimit,
    NotInteger,
    NoSuchKey,
}

/// What a read checks besides id, generation, lengths and CRC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordCheck {
    Extent,
    /// Also the key, as `DISK-RECORD-FORMAT.md` does: breaks RENAME/COPY.
    Key,
}

const MAGIC: u32 = u32::from_le_bytes(*b"KNR1");
const HEAD: usize = 18;

pub fn record_len(klen: usize, vlen: usize) -> usize {
    HEAD + klen + vlen + 4
}

#[derive(Clone, Copy, Default)]
struct Slot {
    off: u64,
    len: u32,
    generation: u32,
    refs: u32,
}

#[derive(Default)]
struct Table {
    slots: Vec<Slot>,
    free: Vec<ExtentId>,
    end: u64,
    garbage: u64,
}

enum Backing {
    Mem(Mutex<Vec<u8>>),
    #[cfg(unix)]
    File(std::fs::File, std::path::PathBuf),
}

pub struct Tier {
    table: Mutex<Table>,
    backing: Backing,
    check: RecordCheck,
    fail_reads: AtomicU32,
    reads: AtomicU64,
}

impl Tier {
    pub fn memory(check: RecordCheck) -> Tier {
        Self::with(Backing::Mem(Mutex::new(Vec::new())), check)
    }

    #[cfg(unix)]
    pub fn file(path: &std::path::Path, check: RecordCheck) -> std::io::Result<Tier> {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        Ok(Self::with(Backing::File(f, path.to_owned()), check))
    }

    fn with(backing: Backing, check: RecordCheck) -> Tier {
        Tier {
            table: Mutex::new(Table::default()),
            backing,
            check,
            fail_reads: AtomicU32::new(0),
            reads: AtomicU64::new(0),
        }
    }

    /// The next `n` reads fail with `Io`.
    pub fn fail_reads(&self, n: u32) {
        self.fail_reads.store(n, Relaxed);
    }

    pub fn reads(&self) -> u64 {
        self.reads.load(Relaxed)
    }

    /// Writes a record; the new extent has one ref, the caller's.
    pub fn write(&self, key: &[u8], value: &[u8]) -> Result<(ExtentId, u32), Error> {
        let len = record_len(key.len(), value.len());
        let (id, generation, off) = {
            let mut t = lock(&self.table);
            let id = match t.free.pop() {
                Some(id) => id,
                None => {
                    t.slots.push(Slot::default());
                    (t.slots.len() - 1) as ExtentId
                }
            };
            let off = t.end;
            t.end += len as u64;
            let s = &mut t.slots[id as usize];
            *s = Slot {
                off,
                len: len as u32,
                generation: s.generation,
                refs: 1,
            };
            (id, s.generation, off)
        };
        let mut buf = Vec::with_capacity(len);
        buf.extend_from_slice(&MAGIC.to_le_bytes());
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&generation.to_le_bytes());
        buf.extend_from_slice(&(key.len() as u16).to_le_bytes());
        buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
        buf.extend_from_slice(key);
        buf.extend_from_slice(value);
        let crc = crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        let done = paused(|| match &self.backing {
            Backing::Mem(m) => {
                let mut m = lock(m);
                let end = off as usize + len;
                if m.len() < end {
                    m.resize(end, 0);
                }
                m[off as usize..end].copy_from_slice(&buf);
                Ok(())
            }
            #[cfg(unix)]
            Backing::File(f, _) => {
                use std::os::unix::fs::FileExt;
                f.write_all_at(&buf, off).map_err(|_| Error::Io)
            }
        });
        if let Err(e) = done {
            self.release(id);
            return Err(e);
        }
        Ok((id, generation))
    }

    /// The extent's generation, for a reader that holds a ref through an entry.
    pub fn generation(&self, id: ExtentId) -> u32 {
        let t = lock(&self.table);
        let s = t.slots[id as usize];
        assert!(s.refs > 0, "generation of a freed extent {id}");
        s.generation
    }

    pub fn add_ref(&self, id: ExtentId) {
        let mut t = lock(&self.table);
        let s = &mut t.slots[id as usize];
        assert!(s.refs > 0, "ref on a freed extent {id}");
        s.refs += 1;
    }

    pub fn release(&self, id: ExtentId) {
        let mut t = lock(&self.table);
        let s = &mut t.slots[id as usize];
        assert!(s.refs > 0, "release of a freed extent {id}");
        s.refs -= 1;
        if s.refs == 0 {
            s.generation = s.generation.wrapping_add(1);
            let len = s.len as u64;
            t.garbage += len;
            t.free.push(id);
        }
    }

    pub fn read(&self, id: ExtentId, generation: u32, key: &[u8]) -> Result<Vec<u8>, Error> {
        self.reads.fetch_add(1, Relaxed);
        let mut left = self.fail_reads.load(Relaxed);
        while left > 0 {
            match self
                .fail_reads
                .compare_exchange(left, left - 1, Relaxed, Relaxed)
            {
                Ok(_) => break,
                Err(now) => left = now,
            }
        }
        if left > 0 {
            return Err(Error::Io);
        }
        let (off, len) = {
            let t = lock(&self.table);
            let s = t.slots.get(id as usize).copied().unwrap_or_default();
            (s.off, s.len as usize)
        };
        let mut buf = vec![0; len];
        match &self.backing {
            Backing::Mem(m) => {
                let m = lock(m);
                buf.copy_from_slice(
                    m.get(off as usize..off as usize + len)
                        .ok_or(Error::Corrupt)?,
                );
            }
            #[cfg(unix)]
            Backing::File(f, _) => {
                use std::os::unix::fs::FileExt;
                f.read_exact_at(&mut buf, off).map_err(|_| Error::Io)?;
            }
        }
        self.decode(&buf, id, generation, key)
    }

    fn decode(
        &self,
        buf: &[u8],
        id: ExtentId,
        generation: u32,
        key: &[u8],
    ) -> Result<Vec<u8>, Error> {
        if buf.len() < HEAD + 4 {
            return Err(Error::Corrupt);
        }
        let u32_at = |at: usize| u32::from_le_bytes(buf[at..at + 4].try_into().unwrap());
        let klen = u16::from_le_bytes(buf[12..14].try_into().unwrap()) as usize;
        let vlen = u32_at(14) as usize;
        let body = buf.len() - 4;
        if u32_at(0) != MAGIC || u32_at(4) != id || HEAD + klen + vlen != body {
            return Err(Error::Corrupt);
        }
        if !cfg!(feature = "mut_record_no_gen") && u32_at(8) != generation {
            return Err(Error::Corrupt);
        }
        if crc32c(&buf[..body]) != u32_at(body) {
            return Err(Error::Corrupt);
        }
        if self.check == RecordCheck::Key && &buf[HEAD..HEAD + klen] != key {
            return Err(Error::Corrupt);
        }
        Ok(buf[HEAD + klen..body].to_vec())
    }

    pub fn refs(&self, id: ExtentId) -> u32 {
        lock(&self.table)
            .slots
            .get(id as usize)
            .map_or(0, |s| s.refs)
    }

    pub fn live(&self) -> (usize, u64) {
        let t = lock(&self.table);
        t.slots
            .iter()
            .filter(|s| s.refs > 0)
            .fold((0, 0), |(n, r), s| (n + 1, r + s.refs as u64))
    }

    /// RAM the extent table takes (slots and free list, at capacity).
    pub fn table_bytes(&self) -> usize {
        let t = lock(&self.table);
        t.slots.capacity() * std::mem::size_of::<Slot>() + t.free.capacity() * 4
    }

    /// Record bytes written, and those no extent names any more.
    pub fn disk_bytes(&self) -> (u64, u64) {
        let t = lock(&self.table);
        (t.end, t.garbage)
    }
}

impl Drop for Tier {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Backing::File(_, path) = &self.backing {
            let _ = std::fs::remove_file(path);
        }
    }
}

const CRC_TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                (c >> 1) ^ 0x82F6_3B78
            } else {
                c >> 1
            };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

pub fn crc32c(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in data {
        c = CRC_TABLE[((c ^ b as u32) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn every_bit_flip_is_caught() {
        let t = Tier::memory(RecordCheck::Extent);
        let (id, generation) = t.write(b"key", b"value bytes").unwrap();
        assert_eq!(t.read(id, generation, b"other").unwrap(), b"value bytes");
        let Backing::Mem(m) = &t.backing else {
            unreachable!()
        };
        let n = lock(m).len();
        for bit in 0..n * 8 {
            lock(m)[bit / 8] ^= 1 << (bit % 8);
            assert!(t.read(id, generation, b"key").is_err(), "bit {bit}");
            lock(m)[bit / 8] ^= 1 << (bit % 8);
        }
    }
}
