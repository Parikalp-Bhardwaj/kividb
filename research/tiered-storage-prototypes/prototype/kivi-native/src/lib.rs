//! KiviDB-native experiment: KiviDB's slot, entry block, slabs and holds,
//! with a COLD form, a flag-gated tier room and architecture C's capture.
//! See README.md and `../../KIVIDB-NATIVE-LAYOUT-RESULTS.md`.

pub mod clock;
pub mod count;
pub mod entry;
pub mod shard;
pub mod slab;
pub mod sync;
pub mod tier;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

use entry::{Entry, EntryRef, Room};
use shard::{ShardMap, Ttl, Written};
use sync::{Mutex, RwLock, lock, read, write};
pub use tier::{Error, ExtentId, RecordCheck, Tier};

/// How an RMW decides that the value it fetched is still the key's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Revalidate {
    /// `ShardMap::holds`: the very entry captured (KiviDB-integration proposal).
    Entry,
    /// The entry captured, or any cold entry naming the same extent.
    Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// Mutate, propagate, then read the old value for the reply.
    WriteFirst,
    /// Capture, fetch, revalidate, mutate and propagate, reply.
    CaptureFirst,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub shards: usize,
    pub check: RecordCheck,
    pub revalidate: Revalidate,
    pub cold_writers_respect_pins: bool,
    /// Captures an RMW may make; it pins its key before the last one.
    pub max_rounds: u32,
    pub reply_limit: usize,
    pub propagate: bool,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            shards: num_shards(),
            check: RecordCheck::Extent,
            revalidate: Revalidate::Value,
            cold_writers_respect_pins: true,
            max_rounds: 2,
            reply_limit: usize::MAX,
            propagate: false,
        }
    }
}

/// `store/mod.rs:144-153`: 8 shards per core, rounded up to a power of two.
pub fn num_shards() -> usize {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8);
    (cores * 8).next_power_of_two()
}

/// `store/mod.rs:33-43`: FNV-1a picks the shard.
fn shard_index(shards: usize, key: &[u8]) -> usize {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) & (shards - 1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Demote {
    Done,
    Absent,
    AlreadyCold,
    Changed,
    Pinned,
    Failed(Error),
}

#[derive(Default, Debug)]
pub struct Stats {
    pub captures: AtomicU64,
    pub applied_from_fetch: AtomicU64,
}

/// What a cold read captured under the shard lock.
pub struct Capture {
    held: Option<EntryRef>,
    pub ext: ExtentId,
    pub generation: u32,
    pub len: u32,
    key: Vec<u8>,
}

/// Reply bytes reserved before a cold read; given back when dropped.
pub struct Reservation<'a> {
    store: &'a Store,
    bytes: usize,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.store.reserved.fetch_sub(self.bytes, Relaxed);
    }
}

pub struct Store {
    shards: Box<[RwLock<ShardMap>]>,
    tier: Arc<Tier>,
    pins: Mutex<HashMap<Vec<u8>, u32>>,
    cfg: Config,
    reserved: AtomicUsize,
    log: Mutex<Vec<String>>,
    pub stats: Stats,
}

fn parse_int(bytes: &[u8]) -> Result<i64, Error> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::NotInteger)
}

impl Store {
    pub fn new(cfg: Config) -> Store {
        Self::with_tier(cfg.clone(), Tier::memory(cfg.check))
    }

    pub fn with_tier(cfg: Config, tier: Tier) -> Store {
        assert!(cfg.shards.is_power_of_two());
        let tier = Arc::new(tier);
        Store {
            shards: (0..cfg.shards)
                .map(|_| RwLock::new(ShardMap::new(tier.clone())))
                .collect(),
            tier,
            pins: Mutex::new(HashMap::new()),
            cfg,
            reserved: AtomicUsize::new(0),
            log: Mutex::new(Vec::new()),
            stats: Stats::default(),
        }
    }

    pub fn tier(&self) -> &Tier {
        &self.tier
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    #[inline(always)]
    fn shard(&self, key: &[u8]) -> &RwLock<ShardMap> {
        &self.shards[shard_index(self.shards.len(), key)]
    }

    fn propagate(&self, line: impl FnOnce() -> String) {
        if self.cfg.propagate {
            lock(&self.log).push(line());
        }
    }

    pub fn log(&self) -> Vec<String> {
        lock(&self.log).clone()
    }

    pub fn reserved(&self) -> usize {
        self.reserved.load(Relaxed)
    }

    fn reserve(&self, bytes: usize) -> Result<Reservation<'_>, Error> {
        let mut cur = self.reserved.load(Relaxed);
        loop {
            let next = cur
                .checked_add(bytes)
                .filter(|&n| n <= self.cfg.reply_limit);
            match self.reserved.compare_exchange(
                cur,
                next.ok_or(Error::ReplyLimit)?,
                Relaxed,
                Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => cur = now,
            }
        }
        Ok(Reservation { store: self, bytes })
    }

    pub fn pin(&self, key: &[u8]) {
        *lock(&self.pins).entry(key.to_vec()).or_insert(0) += 1;
    }

    pub fn unpin(&self, key: &[u8]) {
        let mut pins = lock(&self.pins);
        let n = pins.get_mut(key).expect("unpin of a key not pinned");
        *n -= 1;
        if *n == 0 {
            pins.remove(key);
        }
    }

    pub fn pinned(&self, key: &[u8]) -> bool {
        lock(&self.pins).contains_key(key)
    }

    fn capture(&self, map: &ShardMap, e: Entry) -> Capture {
        let room = e.room().expect("a cold entry has a tier room");
        self.stats.captures.fetch_add(1, Relaxed);
        let held = if cfg!(feature = "mut_capture_no_hold") {
            None
        } else {
            // SAFETY: the caller holds the shard lock that found `e`.
            Some(unsafe { EntryRef::new(e, map.tier()) })
        };
        Capture {
            held,
            ext: room.ext,
            generation: self.tier.generation(room.ext),
            len: room.word,
            key: e.key().to_vec(),
        }
    }

    pub fn fetch(&self, cap: &Capture) -> Result<(Vec<u8>, Reservation<'_>), Error> {
        let r = self.reserve(cap.len as usize)?;
        let bytes = self.tier.read(cap.ext, cap.generation, &cap.key)?;
        Ok((bytes, r))
    }

    fn same_value(&self, e: Entry, cap: &Capture) -> bool {
        if cap.held.as_ref().is_some_and(|h| h.is(e)) {
            return true;
        }
        match self.cfg.revalidate {
            Revalidate::Entry => false,
            Revalidate::Value => {
                e.is_cold()
                    && (cfg!(feature = "mut_revalidate_ignores_extent")
                        || e.room().unwrap().ext == cap.ext)
            }
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut out = Vec::new();
        Ok(self.get_into(key, &mut out)?.then_some(out))
    }

    /// Hot: copied under the read lock, as `resp_bulk` does. Cold: linearizes at the capture.
    #[inline]
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool, Error> {
        let cap = {
            let map = read(self.shard(key));
            match map.lookup(key) {
                None => return Ok(false),
                Some(e) if !e.is_cold() => {
                    out.clear();
                    out.extend_from_slice(e.bytes());
                    return Ok(true);
                }
                Some(e) => self.capture(&map, e),
            }
        };
        let (bytes, _r) = self.fetch(&cap)?;
        out.clear();
        out.extend_from_slice(&bytes);
        Ok(true)
    }

    /// Plain SET: clears the TTL, in place when it can (`strings.rs:435-439`).
    #[inline]
    pub fn set(&self, key: &[u8], value: &[u8]) {
        let replaced = {
            let mut map = write(self.shard(key));
            let w = map.put(key, Ttl::Set(None), Some(value), |k, exp| {
                Entry::inline(k, value, exp, None)
            });
            self.propagate(|| format!("SET {}", show(key)));
            w
        };
        drop(replaced);
    }

    pub fn set_ex(&self, key: &[u8], value: &[u8], expires: u64) {
        let mut map = write(self.shard(key));
        let w = map.put(key, Ttl::Set(Some(expires)), Some(value), |k, exp| {
            Entry::inline(k, value, exp, None)
        });
        self.propagate(|| format!("SET {} PXAT", show(key)));
        drop(map);
        drop(w);
    }

    pub fn del(&self, key: &[u8]) -> bool {
        let taken = {
            let mut map = write(self.shard(key));
            let t = map.remove(key);
            if t.is_some() {
                self.propagate(|| format!("DEL {}", show(key)));
            }
            t
        };
        taken.is_some_and(|t| !shard::expired(t.entry()))
    }

    pub fn expire_at(&self, key: &[u8], ms: u64) -> bool {
        let mut map = write(self.shard(key));
        let done = map.set_expires(key, ms);
        if done {
            self.propagate(|| format!("PEXPIREAT {}", show(key)));
        }
        done
    }

    pub fn persist(&self, key: &[u8]) -> bool {
        let mut map = write(self.shard(key));
        let done = map.persist(key);
        if done {
            self.propagate(|| format!("PERSIST {}", show(key)));
        }
        done
    }

    pub fn ttl(&self, key: &[u8]) -> Option<u64> {
        read(self.shard(key)).lookup(key).and_then(|e| e.expires())
    }

    pub fn is_cold(&self, key: &[u8]) -> Option<bool> {
        read(self.shard(key)).lookup(key).map(|e| e.is_cold())
    }

    pub fn room(&self, key: &[u8]) -> Option<Room> {
        read(self.shard(key)).lookup(key).and_then(|e| e.room())
    }

    /// Architecture C's RMW with its late pin; `between` runs after each fetch, unlocked.
    pub fn rmw<R>(
        &self,
        key: &[u8],
        between: &mut dyn FnMut(u32),
        mut apply: impl FnMut(&mut ShardMap, Option<&[u8]>) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let mut pinned = false;
        let mut captures = 0;
        let mut fetched: Option<(Capture, Vec<u8>, Reservation<'_>)> = None;
        let result = loop {
            if !pinned && captures + 1 >= self.cfg.max_rounds {
                self.pin(key);
                pinned = true;
            }
            let mut map = write(self.shard(key));
            let cap = match map.lookup(key) {
                None => break apply(&mut map, None),
                Some(e) if !e.is_cold() => break apply(&mut map, Some(e.bytes())),
                Some(e) => match &fetched {
                    Some((cap, bytes, _)) if self.same_value(e, cap) => {
                        self.stats.applied_from_fetch.fetch_add(1, Relaxed);
                        break apply(&mut map, Some(bytes));
                    }
                    _ if captures >= self.cfg.max_rounds => break Err(Error::Unbounded),
                    _ => self.capture(&map, e),
                },
            };
            drop(map);
            captures += 1;
            drop(fetched.take());
            match self.fetch(&cap) {
                Ok((bytes, r)) => fetched = Some((cap, bytes, r)),
                Err(e) => break Err(e),
            }
            between(captures);
        };
        if pinned {
            self.unpin(key);
        }
        result
    }

    pub fn incr(&self, key: &[u8]) -> Result<i64, Error> {
        self.incr_with(key, &mut |_| {})
    }

    /// INCR keeps the TTL (`set_str`, `Ttl::Keep`).
    pub fn incr_with(&self, key: &[u8], between: &mut dyn FnMut(u32)) -> Result<i64, Error> {
        let mut old = None;
        let r = self.rmw(key, between, |map, cur| {
            let n = cur
                .map_or(Ok(0), parse_int)?
                .checked_add(1)
                .ok_or(Error::NotInteger)?;
            let s = n.to_string();
            let w = map.put(key, Ttl::Keep, Some(s.as_bytes()), |k, exp| {
                Entry::inline(k, s.as_bytes(), exp, None)
            });
            self.propagate(|| format!("INCR {}", show(key)));
            old = Some(w);
            Ok(n)
        });
        drop(old);
        r
    }

    /// GETDEL. `WriteFirst` is the integration proposal's shortcut.
    pub fn getdel(&self, key: &[u8], order: Order) -> Result<Option<Vec<u8>>, Error> {
        self.getdel_with(key, order, &mut |_| {})
    }

    pub fn getdel_with(
        &self,
        key: &[u8],
        order: Order,
        between: &mut dyn FnMut(u32),
    ) -> Result<Option<Vec<u8>>, Error> {
        match order {
            Order::WriteFirst => {
                let taken = {
                    let mut map = write(self.shard(key));
                    let t = map.remove(key).filter(|t| !shard::expired(t.entry()));
                    if t.is_some() {
                        self.propagate(|| format!("GETDEL {}", show(key)));
                    }
                    t
                };
                match taken {
                    None => Ok(None),
                    Some(t) => self.reply_from(t.entry()).map(Some),
                }
            }
            Order::CaptureFirst => {
                let mut taken = None;
                let r = self.rmw(key, between, |map, cur| {
                    let Some(v) = cur else { return Ok(None) };
                    let v = v.to_vec();
                    taken = map.remove(key);
                    self.propagate(|| format!("GETDEL {}", show(key)));
                    Ok(Some(v))
                });
                drop(taken);
                r
            }
        }
    }

    pub fn getset(&self, key: &[u8], value: &[u8], order: Order) -> Result<Option<Vec<u8>>, Error> {
        let make = |k: &[u8], exp| Entry::inline(k, value, exp, None);
        match order {
            Order::WriteFirst => {
                let w = {
                    let mut map = write(self.shard(key));
                    let w = map.put(key, Ttl::Set(None), None, make);
                    self.propagate(|| format!("GETSET {}", show(key)));
                    w
                };
                match w {
                    Written::Replaced(t) if !shard::expired(t.entry()) => {
                        self.reply_from(t.entry()).map(Some)
                    }
                    _ => Ok(None),
                }
            }
            Order::CaptureFirst => {
                let mut old = None;
                let r = self.rmw(key, &mut |_| {}, |map, cur| {
                    let v = cur.map(<[u8]>::to_vec);
                    old = Some(map.put(key, Ttl::Set(None), None, make));
                    self.propagate(|| format!("GETSET {}", show(key)));
                    Ok(v)
                });
                drop(old);
                r
            }
        }
    }

    fn reply_from(&self, e: Entry) -> Result<Vec<u8>, Error> {
        if !e.is_cold() {
            return Ok(e.bytes().to_vec());
        }
        let room = e.room().unwrap();
        let _r = self.reserve(room.word as usize)?;
        self.tier
            .read(room.ext, self.tier.generation(room.ext), e.key())
    }

    fn two_shards(&self, a: &[u8], b: &[u8]) -> (usize, usize) {
        (
            shard_index(self.shards.len(), a),
            shard_index(self.shards.len(), b),
        )
    }

    fn with_two<R>(
        &self,
        src: &[u8],
        dst: &[u8],
        f: impl FnOnce(&mut ShardMap, Option<&mut ShardMap>) -> R,
    ) -> R {
        let (i, j) = self.two_shards(src, dst);
        if i == j {
            let mut m = write(&self.shards[i]);
            return f(&mut m, None);
        }
        let (mut a, mut b) = if i < j {
            let a = write(&self.shards[i]);
            (a, write(&self.shards[j]))
        } else {
            let b = write(&self.shards[j]);
            (write(&self.shards[i]), b)
        };
        f(&mut a, Some(&mut b))
    }

    /// An entry for `key` with `e`'s value and `expires`, owning its own extent ref.
    fn copy_of(&self, e: Entry, key: &[u8], expires: Option<u64>) -> Entry {
        let room = e.room();
        if let Some(r) = room
            && !cfg!(feature = "mut_copy_no_ref")
        {
            self.tier.add_ref(r.ext);
        }
        if e.is_cold() {
            Entry::cold(key, room.unwrap(), expires)
        } else {
            Entry::inline(key, e.bytes(), expires, room)
        }
    }

    fn cold_write_refused(&self, e: Entry, dst: &[u8]) -> bool {
        e.is_cold()
            && self.cfg.cold_writers_respect_pins
            && !cfg!(feature = "mut_cold_writer_ignores_pin")
            && self.pinned(dst)
    }

    /// `generics.rs:955-1060`: remove, `into_value`, `insert_expiring` under `dst`.
    pub fn rename(&self, src: &[u8], dst: &[u8]) -> Result<(), Error> {
        let mut gone = Vec::new();
        let r = self.with_two(src, dst, |a, b| {
            let e = a.lookup(src).ok_or(Error::NoSuchKey)?;
            if self.cold_write_refused(e, dst) {
                return Err(Error::Busy);
            }
            let expires = e.expires();
            let new = self.copy_of(e, dst, expires);
            gone.push(a.remove(src));
            let to = b.unwrap_or(a);
            gone.push(match to.put(dst, Ttl::Set(expires), None, |_, _| new) {
                Written::Replaced(t) => Some(t),
                _ => None,
            });
            self.propagate(|| format!("RENAME {} {}", show(src), show(dst)));
            Ok(())
        });
        drop(gone);
        r
    }

    /// COPY: the destination shares the extent of a cold source.
    pub fn copy(&self, src: &[u8], dst: &[u8], replace: bool) -> Result<bool, Error> {
        let mut gone = None;
        let r = self.with_two(src, dst, |a, b| {
            let Some(e) = a.lookup(src) else {
                return Ok(false);
            };
            let to = b.unwrap_or(a);
            if !replace && to.lookup(dst).is_some() {
                return Ok(false);
            }
            if self.cold_write_refused(e, dst) {
                return Err(Error::Busy);
            }
            let new = self.copy_of(e, dst, e.expires());
            if let Written::Replaced(t) = to.put(dst, Ttl::Set(e.expires()), None, |_, _| new) {
                gone = Some(t);
            }
            self.propagate(|| format!("COPY {} {}", show(src), show(dst)));
            Ok(true)
        });
        drop(gone);
        r
    }

    pub fn flushdb(&self) {
        for s in self.shards.iter() {
            let old = std::mem::replace(&mut *write(s), ShardMap::new(self.tier.clone()));
            drop(old);
        }
    }

    pub fn demote(&self, key: &[u8]) -> Demote {
        self.demote_with(key, &mut || {})
    }

    /// D1 hold the entry; D2 write the record unlocked; D4 install if `holds` and unpinned.
    pub fn demote_with(&self, key: &[u8], during: &mut dyn FnMut()) -> Demote {
        let (held, clean, bytes) = {
            let map = read(self.shard(key));
            let Some(e) = map.lookup(key) else {
                return Demote::Absent;
            };
            if e.is_cold() {
                return Demote::AlreadyCold;
            }
            let clean = e.room().map(|r| r.ext);
            if let Some(ext) = clean {
                self.tier.add_ref(ext);
            }
            let bytes = if clean.is_none() {
                e.bytes().to_vec()
            } else {
                Vec::new()
            };
            (map.get_ref(key).unwrap(), clean, bytes)
        };
        let len = held.entry().value_len() as u32;
        let ext = match clean {
            Some(ext) => ext,
            None => match self.tier.write(key, &bytes) {
                Ok((ext, _)) => ext,
                Err(e) => return Demote::Failed(e),
            },
        };
        during();
        let mut taken = None;
        let outcome = {
            let mut map = write(self.shard(key));
            if self.pinned(key) {
                Demote::Pinned
            } else {
                taken = map.swap(key, |old| {
                    (cfg!(feature = "mut_d4_no_identity") || held.is(old))
                        .then(|| Entry::cold(key, Room { ext, word: len }, old.expires()))
                });
                if taken.is_some() {
                    Demote::Done
                } else {
                    Demote::Changed
                }
            }
        };
        drop(held);
        drop(taken);
        if outcome != Demote::Done {
            self.tier.release(ext);
        }
        outcome
    }

    /// With `keep_clean` the hot entry keeps the extent in its tier room.
    pub fn promote(&self, key: &[u8], keep_clean: bool, tick: u32) -> Result<bool, Error> {
        let cap = {
            let map = read(self.shard(key));
            match map.lookup(key) {
                Some(e) if e.is_cold() => self.capture(&map, e),
                _ => return Ok(false),
            }
        };
        let (bytes, _r) = self.fetch(&cap)?;
        if keep_clean {
            self.tier.add_ref(cap.ext);
        }
        let room = keep_clean.then_some(Room {
            ext: cap.ext,
            word: tick,
        });
        let taken = write(self.shard(key)).swap(key, |old| {
            self.same_value(old, &cap)
                .then(|| Entry::inline(key, &bytes, old.expires(), room))
        });
        if taken.is_none() && keep_clean {
            self.tier.release(cap.ext);
        }
        Ok(taken.is_some())
    }

    /// A cold read's first half, for tests that interleave by hand.
    pub fn capture_cold(&self, key: &[u8]) -> Option<Capture> {
        let map = read(self.shard(key));
        map.lookup(key)
            .filter(|e| e.is_cold())
            .map(|e| self.capture(&map, e))
    }

    /// A hold on the key's entry, as a frozen snapshot takes.
    pub fn hold(&self, key: &[u8]) -> Option<EntryRef> {
        read(self.shard(key)).get_ref(key)
    }

    /// The entry's address: unique only while it lives (`EntryView::id`).
    pub fn entry_id(&self, key: &[u8]) -> Option<usize> {
        read(self.shard(key)).get_ref(key).map(|h| h.id())
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| read(s).len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn index_refs(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| read(s).entries().filter(|e| e.has_tier()).count() as u64)
            .sum()
    }

    pub fn assert_no_leaks(&self) {
        assert_eq!(
            self.tier.live().1,
            self.index_refs(),
            "extent refs vs index"
        );
        assert_eq!(self.reserved(), 0, "reply bytes still reserved");
        assert!(lock(&self.pins).is_empty(), "pins left");
    }

    /// RAM by part: (hash tables, entry blocks at class size, TTL lists, extent table).
    pub fn bytes_by_part(&self) -> (usize, usize, usize, usize) {
        let (mut table, mut blocks, mut ttl) = (0, 0, 0);
        for s in self.shards.iter() {
            let m = read(s);
            let b = m.buckets();
            if b > 0 {
                table += b * std::mem::size_of::<entry::Slot>() + b + 16;
            }
            blocks += m.entries().map(|e| e.block_bytes()).sum::<usize>();
            ttl += m.ttl_bytes();
        }
        (table, blocks, ttl, self.tier.table_bytes())
    }
}

fn show(key: &[u8]) -> String {
    String::from_utf8_lossy(key).into_owned()
}
