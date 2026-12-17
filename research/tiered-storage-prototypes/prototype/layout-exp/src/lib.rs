//! Candidate map-entry layouts for the tiered store (COMPACT-ENTRY-RESEARCH.md).
//!
//! Every layout sits behind the same `Store`: 64 shards, `std::sync::RwLock`,
//! the tierpoc FxHash, `Box<[u8]>` keys, `Arc<[u8]>` values and the system
//! allocator. Only what a shard keeps per key differs.
//!
//! What architecture C needs from every layout:
//! - a logical version that never repeats for a key, kept by demotion and
//!   promotion, and larger after DEL and re-create (drawn from the shard's
//!   counter, which only grows);
//! - a cold locator, with the index owning one ref on its extent;
//! - a clean copy: a hot value plus an extent that still holds it;
//! - promotion metadata: the ghost bit and the promotion tick.
//!
//! "Eager" layouts store a version in every entry and bump it on every SET.
//! "Lazy" layouts give a value its version the first time it is demoted, and
//! keep it until the value is overwritten or deleted. Nothing reads the
//! version of a value that was never demoted: hot GET and RMW serve it
//! directly, and the demoter checks its snapshot by `Arc` identity.

pub mod count;
pub mod hash;
pub mod layouts;
pub mod tier;

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, RwLock};

pub use hash::hash_key;
pub use tier::{ExtentId, Tier};

pub type Bytes = Arc<[u8]>;

/// What a lookup under the read lock found. A cold value is captured: the
/// caller already holds a ref on `ext`.
pub enum Found {
    Hot(Bytes),
    Cold(Capture),
    Absent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capture {
    pub ext: ExtentId,
    pub ver: u64,
    pub len: u32,
}

/// What demotion starts from (taken under the read lock).
pub enum Demote {
    /// A hot value with no extent: write a record, then install it.
    Dirty { bytes: Bytes, ver: Option<u64> },
    /// A hot value with a clean copy: dropping the bytes is enough.
    Clean,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Footprint {
    pub len: usize,
    pub capacity: usize,
    pub slot_bytes: usize,
    pub side_len: usize,
    pub side_capacity: usize,
    pub side_slot_bytes: usize,
    /// Estimated from hashbrown's layout: buckets x (slot + 1 control byte).
    pub table_bytes: usize,
    /// Side storage: slab capacity, boxes, or the side map's table.
    pub side_bytes: usize,
}

impl Footprint {
    pub fn add(&mut self, o: Footprint) {
        self.len += o.len;
        self.capacity += o.capacity;
        self.side_len += o.side_len;
        self.side_capacity += o.side_capacity;
        self.table_bytes += o.table_bytes;
        self.side_bytes += o.side_bytes;
        self.slot_bytes = o.slot_bytes;
        self.side_slot_bytes = o.side_slot_bytes;
    }
}

/// One shard's index. Methods taking `&self` run under the read lock,
/// `&mut self` under the write lock.
pub trait Layout: Default + Send + Sync + 'static {
    const NAME: &'static str;
    /// Whether SET takes a fresh version from the shard counter.
    const EAGER_VERSION: bool;
    const TIERED: bool = true;

    /// A cold value is captured here: ref taken, ghost bit set.
    fn get(&self, tier: &Tier, key: &[u8]) -> Found;
    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, ver: u64);
    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool;
    /// `None` when absent, cold, or promoted less than `floor` ticks ago.
    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote>;
    /// Installs `ext` (holding `expect` at `ver`) if the key still holds
    /// exactly `expect`. The caller releases `ext` on `false`.
    fn install_cold(&mut self, key: &[u8], expect: &Bytes, ext: ExtentId, ver: u64) -> bool;
    /// Drops the hot bytes of a clean copy, keeping its extent.
    fn drop_clean(&mut self, key: &[u8]) -> bool;
    /// Installs bytes read from `ext` if the key is still cold at `ext`.
    /// The index's ref moves to the clean copy, or is released.
    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool;
    fn version(&self, key: &[u8]) -> Option<u64>;
    /// `(cold, has_extent)` for a present key.
    fn state(&self, key: &[u8]) -> Option<(bool, bool)>;
    fn footprint(&self) -> Footprint;
}

#[repr(align(128))]
struct Shard<L> {
    lock: RwLock<L>,
    next: AtomicU64,
}

pub struct Store<L> {
    shards: Box<[Shard<L>]>,
    shift: u32,
    pub tier: Tier,
}

pub const SHARDS: usize = 64;

impl<L: Layout> Default for Store<L> {
    fn default() -> Self {
        Store::new(SHARDS)
    }
}

impl<L: Layout> Store<L> {
    pub fn new(shards: usize) -> Self {
        assert!(shards.is_power_of_two() && shards > 1);
        Store {
            shards: (0..shards)
                .map(|_| Shard {
                    lock: RwLock::new(L::default()),
                    next: AtomicU64::new(0),
                })
                .collect(),
            shift: 64 - shards.trailing_zeros(),
            tier: Tier::default(),
        }
    }

    fn shard(&self, key: &[u8]) -> &Shard<L> {
        &self.shards[(hash_key(key) >> self.shift) as usize]
    }

    /// Hot values are served under the read lock; a cold one is captured
    /// there and read from the tier with no lock held.
    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        let found = self.shard(key).lock.read().unwrap().get(&self.tier, key);
        match found {
            Found::Hot(b) => Some(b),
            Found::Absent => None,
            Found::Cold(c) => {
                let bytes = self.tier.read(c.ext, key, c.ver);
                self.tier.release(c.ext);
                Some(bytes)
            }
        }
    }

    /// A GET that promotes a cold value it reads.
    pub fn get_promote(&self, key: &[u8], keep_clean: bool, now: u32) -> Option<Bytes> {
        let shard = self.shard(key);
        let found = shard.lock.read().unwrap().get(&self.tier, key);
        match found {
            Found::Hot(b) => Some(b),
            Found::Absent => None,
            Found::Cold(c) => {
                let bytes = self.tier.read(c.ext, key, c.ver);
                shard.lock.write().unwrap().promote(&self.tier, key, c.ext, bytes.clone(), keep_clean, now);
                self.tier.release(c.ext);
                Some(bytes)
            }
        }
    }

    pub fn capture(&self, key: &[u8]) -> Found {
        self.shard(key).lock.read().unwrap().get(&self.tier, key)
    }

    pub fn set(&self, key: &[u8], bytes: Bytes) {
        let shard = self.shard(key);
        let mut g = shard.lock.write().unwrap();
        let ver = if L::EAGER_VERSION { shard.next.fetch_add(1, Relaxed) + 1 } else { 0 };
        g.set(&self.tier, key, bytes, ver);
    }

    pub fn del(&self, key: &[u8]) -> bool {
        self.shard(key).lock.write().unwrap().del(&self.tier, key)
    }

    /// D1 snapshot under the read lock, D2 record written with no lock, D4
    /// install under the write lock if nothing changed meanwhile.
    pub fn demote(&self, key: &[u8], now: u32, floor: u32) -> bool {
        self.demote_racing(key, now, floor, || {})
    }

    /// `demote` with `between` run after the record is written and before
    /// the install: what tests use to race a write against D2.
    pub fn demote_racing(&self, key: &[u8], now: u32, floor: u32, between: impl FnOnce()) -> bool {
        if !L::TIERED {
            return false;
        }
        let shard = self.shard(key);
        let from = shard.lock.read().unwrap().demote_from(key, now, floor);
        let (bytes, ver) = match from {
            None => return false,
            Some(Demote::Clean) => return shard.lock.write().unwrap().drop_clean(key),
            Some(Demote::Dirty { bytes, ver }) => {
                // A value demoted for the first time gets its version now.
                let ver = ver.unwrap_or_else(|| shard.next.fetch_add(1, Relaxed) + 1);
                (bytes, ver)
            }
        };
        let ext = self.tier.write(key, ver, &bytes);
        between();
        let done = shard.lock.write().unwrap().install_cold(key, &bytes, ext, ver);
        if !done {
            self.tier.release(ext);
        }
        done
    }

    pub fn version(&self, key: &[u8]) -> Option<u64> {
        self.shard(key).lock.read().unwrap().version(key)
    }

    pub fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        self.shard(key).lock.read().unwrap().state(key)
    }

    pub fn footprint(&self) -> Footprint {
        let mut f = Footprint::default();
        for s in self.shards.iter() {
            f.add(s.lock.read().unwrap().footprint());
        }
        f
    }

    pub fn len(&self) -> usize {
        self.footprint().len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Every layout's name, in report order.
pub const NAMES: [&str; 8] = ["plain", "a", "a-min", "b-slab", "b-map", "c-enum", "d-box", "d-split"];

/// Runs `$body` with `$S` bound to the `Store` type of layout `$name`.
#[macro_export]
macro_rules! with_layout {
    ($name:expr, $S:ident => $body:expr) => {{
        use $crate::layouts::*;
        match $name {
            "plain" => { type $S = $crate::Store<plain::Plain>; $body }
            "a" => { type $S = $crate::Store<a::A>; $body }
            "a-min" => { type $S = $crate::Store<amin::AMin>; $body }
            "b-slab" => { type $S = $crate::Store<bslab::BSlab>; $body }
            "b-map" => { type $S = $crate::Store<bmap::BMap>; $body }
            "c-enum" => { type $S = $crate::Store<cenum::CEnum>; $body }
            "d-box" => { type $S = $crate::Store<dbox::DBox>; $body }
            "d-split" => { type $S = $crate::Store<dsplit::DSplit>; $body }
            other => panic!("unknown layout {other:?}; one of {:?}", $crate::NAMES),
        }
    }};
}
