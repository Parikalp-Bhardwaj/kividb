use std::collections::HashMap;
use std::sync::Arc;

use crate::hash::FxBuild;
use crate::reply::ReplyBudget;
use crate::tier::{ExtentId, Tier};
use crate::sync::{AtomicBool, AtomicU32, Ordering, RwLock, RwLockReadGuard, RwLockWriteGuard};
use crate::{Bytes, Error};

pub enum Val {
    /// `clean` is an extent that still holds exactly these bytes, kept by a
    /// promotion with `keep_clean_copy`; the index owns one ref on it.
    Hot { bytes: Bytes, clean: Option<ExtentId> },
    /// `len` is the stored value length, used to reserve reply bytes.
    Cold { ext: ExtentId, len: u32 },
}

pub struct Entry {
    pub val: Val,
    /// Logical version: changes on every write, never on demotion or
    /// promotion, and never repeats for a key (drawn from `ShardMap::next`).
    pub ver: u64,
    /// Entry identity, only for the deliberately wrong entry-pin variant.
    pub id: u64,
    pub entry_pins: AtomicU32,
    /// Ghost bit for `Promote::OnSecondMiss`: set by the first cold miss.
    pub missed: AtomicBool,
    pub promoted_at: Option<u64>,
}

impl Entry {
    pub fn extent(&self) -> Option<ExtentId> {
        match self.val {
            Val::Hot { clean, .. } => clean,
            Val::Cold { ext, .. } => Some(ext),
        }
    }

    pub fn is_cold(&self) -> bool {
        matches!(self.val, Val::Cold { .. })
    }
}

pub struct ShardMap {
    pub map: HashMap<Box<[u8]>, Entry, FxBuild>,
    /// Shard-wide counter for versions and entry ids. A key always maps to
    /// this shard and the counter only grows, so a key's versions are strictly
    /// increasing across DEL and re-create: no (key, ver) pair repeats.
    next: u64,
    /// Bytes of the hot values in this shard, summed by `Store::memory`.
    pub resident: u64,
    /// Values that left the index while something else still held them,
    /// each charged on the global budget until it is the only owner.
    retained: Vec<Bytes>,
    reap_at: usize,
    budget: Arc<ReplyBudget>,
    /// Strict mode: `budget` also counts resident values and key metadata.
    strict: bool,
    /// Strict mode: the estimated metadata of this shard's keys.
    pub meta: u64,
}

/// Strict mode's estimate of what a key costs besides its value bytes: the
/// key, its map slot at the lowest load factor after the table doubles
/// (7/16), the value's `Arc` header, allocator rounding and an extent slot.
/// The old and new tables during a resize are not covered.
pub fn key_overhead(key: &[u8]) -> usize {
    const SLOT: usize = std::mem::size_of::<(Box<[u8]>, Entry)>() + 1;
    key.len() + SLOT * 16 / 7 + 16 + 16 + 16
}

impl ShardMap {
    pub fn next_ver(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// Strict mode: admits a write of `len` bytes to `key`. Must run under
    /// this shard's write lock, so the old value's count cannot grow before
    /// the write frees it (clones are only made under the shard lock).
    pub fn admit(&self, key: &[u8], len: usize) -> Result<(), Error> {
        if !self.strict {
            return Ok(());
        }
        let (add, frees) = self.cost(key, len);
        self.budget.admit(add, frees)
    }

    /// Strict mode: (bytes a write of `len` to `key` adds, bytes it frees).
    pub fn cost(&self, key: &[u8], len: usize) -> (usize, usize) {
        match self.map.get(key) {
            None => (len + key_overhead(key), 0),
            Some(e) => match &e.val {
                Val::Hot { bytes, .. } if Arc::strong_count(bytes) == 1 => (len, bytes.len()),
                _ => (len, 0),
            },
        }
    }

    /// Every write goes through here: new logical version, old extent (cold
    /// value or clean copy) released under this shard's write lock. In
    /// strict mode the caller has admitted it.
    pub fn write(&mut self, tier: &dyn Tier, key: &[u8], bytes: Bytes) {
        let ver = self.next_ver();
        self.resident += bytes.len() as u64;
        let val = Val::Hot { bytes, clean: None };
        let old = match self.map.get_mut(key) {
            Some(e) => {
                if let Some(ext) = e.extent() {
                    tier.release(ext);
                }
                // The entry-pin variant models KiviDB: a held entry is not
                // changed in place; the key gets a new, unheld entry.
                if e.entry_pins.load(Ordering::Relaxed) > 0 {
                    e.id = ver;
                    e.entry_pins = AtomicU32::new(0);
                }
                e.ver = if cfg!(feature = "mut_version_reset") { e.ver + 1 } else { ver };
                e.missed = AtomicBool::new(false);
                e.promoted_at = None;
                Some(std::mem::replace(&mut e.val, val))
            }
            None => {
                if self.strict {
                    self.meta += key_overhead(key) as u64;
                }
                let ver = if cfg!(feature = "mut_version_reset") { 1 } else { ver };
                self.map.insert(key.into(), Entry::new(val, ver, ver));
                None
            }
        };
        if let Some(Val::Hot { bytes, .. }) = old {
            self.retire(bytes);
        }
    }

    /// A hot value leaves the index (overwrite, DEL, demotion). Must run
    /// under the shard write lock: clones of an indexed value are only made
    /// under this lock, so a count of 1 here means nobody else can have it.
    pub fn retire(&mut self, bytes: Bytes) {
        self.resident -= bytes.len() as u64;
        if Arc::strong_count(&bytes) == 1 || cfg!(feature = "mut_retire_without_transfer") {
            if self.strict {
                self.budget.free(bytes.len());
            }
            return;
        }
        self.budget.retain(bytes.len());
        self.retained.push(bytes);
        if self.retained.len() >= self.reap_at {
            self.reap();
            self.reap_at = (self.retained.len() * 2).max(16);
        }
    }

    /// Frees the retained values nothing else holds any more, and their
    /// charges. Returns the bytes released.
    pub fn reap(&mut self) -> usize {
        let mut freed = 0;
        self.retained.retain(|b| {
            let held = Arc::strong_count(b) > 1;
            if !held {
                freed += b.len();
            }
            held
        });
        self.budget.release_retained(freed);
        freed
    }

    pub fn retained_values(&self) -> usize {
        self.retained.len()
    }

    pub fn remove(&mut self, tier: &dyn Tier, key: &[u8]) -> bool {
        let Some(e) = self.map.remove(key) else {
            return false;
        };
        if self.strict {
            self.meta -= key_overhead(key) as u64;
            self.budget.free(key_overhead(key));
        }
        if let Some(ext) = e.extent() {
            if cfg!(feature = "mut_free_on_del") {
                tier.free_now(ext);
            } else {
                tier.release(ext);
            }
        }
        if let Val::Hot { bytes, .. } = e.val {
            self.retire(bytes);
        }
        true
    }
}

impl Entry {
    pub fn new(val: Val, ver: u64, id: u64) -> Entry {
        Entry {
            val,
            ver,
            id,
            entry_pins: AtomicU32::new(0),
            missed: AtomicBool::new(false),
            promoted_at: None,
        }
    }
}

pub struct Shard {
    pub lock: RwLock<ShardMap>,
}

impl Shard {
    pub fn new(budget: Arc<ReplyBudget>) -> Shard {
        let strict = budget.is_strict();
        Shard {
            lock: RwLock::new(ShardMap {
                map: HashMap::with_hasher(FxBuild),
                next: 0,
                resident: 0,
                retained: Vec::new(),
                reap_at: 16,
                budget,
                strict,
                meta: 0,
            }),
        }
    }
}

/// Guards for the shards a command touches, taken in ascending shard order
/// so multi-key commands cannot deadlock against each other. One shard needs
/// no allocation.
pub struct Guards<G> {
    one: Option<(usize, G)>,
    many: Vec<(usize, G)>,
}

impl<G> Guards<G> {
    fn take<'a>(shards: &'a [Shard], ids: &[usize], lock: impl Fn(&'a Shard) -> G) -> Guards<G> {
        if let [id] = ids {
            return Guards {
                one: Some((*id, lock(&shards[*id]))),
                many: Vec::new(),
            };
        }
        let mut order = ids.to_vec();
        if cfg!(feature = "mut_lock_order") {
            let mut seen = Vec::new();
            order.retain(|id| !seen.contains(id) && {
                seen.push(*id);
                true
            });
        } else {
            order.sort_unstable();
            order.dedup();
        }
        Guards {
            one: None,
            many: order.into_iter().map(|id| (id, lock(&shards[id]))).collect(),
        }
    }

    fn find(&self, shard: usize) -> usize {
        self.many.iter().position(|(id, _)| *id == shard).unwrap()
    }
}

impl<'a> Guards<RwLockReadGuard<'a, ShardMap>> {
    pub fn read(shards: &'a [Shard], ids: &[usize]) -> Self {
        Guards::take(shards, ids, |s| s.lock.read().unwrap())
    }

    pub fn get(&self, shard: usize) -> &ShardMap {
        match &self.one {
            Some((_, g)) => g,
            None => &self.many[self.find(shard)].1,
        }
    }
}

impl<'a> Guards<RwLockWriteGuard<'a, ShardMap>> {
    pub fn write(shards: &'a [Shard], ids: &[usize]) -> Self {
        Guards::take(shards, ids, |s| s.lock.write().unwrap())
    }

    pub fn get_mut(&mut self, shard: usize) -> &mut ShardMap {
        if self.one.is_some() {
            return &mut self.one.as_mut().unwrap().1;
        }
        let at = self.find(shard);
        &mut self.many[at].1
    }
}
