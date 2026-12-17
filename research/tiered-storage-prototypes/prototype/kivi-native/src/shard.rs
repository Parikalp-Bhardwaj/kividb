// Adapted from KiviDB cb78c223 (AGPL-3.0-only), changed 2026-12-15; see LICENSE and NOTICE.
//! One shard's table of 8-byte slots (`store/shard_map.rs:341-370`), with
//! KiviDB's `put` (in place or a new entry, `:885-985`), `get_ref`/`holds`
//! (`:858-871`), `set_expires`/`persist` (`:1207-1268`) and `remove`
//! (`:1340-1361`). Not reproduced: incremental growth through `old`
//! (hashbrown grows the table at once here), the access-word policies, the
//! near/far split of the TTL list (one list of entry pointers here, the same
//! 8 bytes a key), document and expiry notifications.

use std::sync::Arc;

use hashbrown::HashTable;

use crate::clock;
use crate::entry::{Entry, EntryRef, Slot, Taken};
use crate::tier::Tier;

#[derive(Clone, Copy)]
pub enum Ttl {
    Keep,
    Set(Option<u64>),
}

pub enum Written {
    InPlace,
    New,
    Replaced(Taken),
}

#[inline(always)]
pub fn expired(e: Entry) -> bool {
    e.has_ttl() && e.expires().is_some_and(|t| t <= clock::now())
}

pub struct ShardMap {
    table: HashTable<Slot>,
    hash: ahash::RandomState,
    ttl: Vec<Entry>,
    tier: Arc<Tier>,
}

impl ShardMap {
    pub fn new(tier: Arc<Tier>) -> ShardMap {
        ShardMap {
            table: HashTable::new(),
            hash: ahash::RandomState::with_seeds(1, 2, 3, 4),
            ttl: Vec::new(),
            tier,
        }
    }

    pub fn tier(&self) -> &Arc<Tier> {
        &self.tier
    }

    #[inline(always)]
    fn hash_of(&self, key: &[u8]) -> u64 {
        self.hash.hash_one(key)
    }

    #[inline(always)]
    fn find(&self, hash: u64, key: &[u8]) -> Option<Slot> {
        self.table
            .find(hash, |s| s.may_be(hash) && s.entry().has_key(key))
            .copied()
    }

    #[inline(always)]
    pub fn lookup(&self, key: &[u8]) -> Option<Entry> {
        self.find(self.hash_of(key), key)
            .map(|s| s.entry())
            .filter(|e| !expired(*e))
    }

    pub fn get_ref(&self, key: &[u8]) -> Option<EntryRef> {
        // SAFETY: the entry is in this table, which the caller has locked.
        self.lookup(key)
            .map(|e| unsafe { EntryRef::new(e, &self.tier) })
    }

    pub fn holds(&self, key: &[u8], held: &EntryRef) -> bool {
        self.lookup(key).is_some_and(|e| held.is(e))
    }

    fn ttl_push(&mut self, e: Entry) {
        e.set_pos(self.ttl.len());
        self.ttl.push(e);
    }

    fn ttl_take(&mut self, e: Entry) {
        let pos = e.pos();
        self.ttl.swap_remove(pos);
        if let Some(moved) = self.ttl.get(pos) {
            moved.set_pos(pos);
        }
    }

    fn ttl_replaced(&mut self, old: Entry, new: Entry) {
        match (old.has_ttl(), new.has_ttl()) {
            (true, true) => {
                new.set_pos(old.pos());
                self.ttl[old.pos()] = new;
            }
            (true, false) => self.ttl_take(old),
            (false, true) => self.ttl_push(new),
            (false, false) => {}
        }
    }

    /// `shard_map.rs:885-985`: in place if the TTL room stays and `fits_in_place`.
    pub fn put(
        &mut self,
        key: &[u8],
        ttl: Ttl,
        in_place: Option<&[u8]>,
        make: impl FnOnce(&[u8], Option<u64>) -> Entry,
    ) -> Written {
        let hash = self.hash_of(key);
        let hasher = &self.hash;
        match self.table.entry(
            hash,
            |s| s.may_be(hash) && s.entry().has_key(key),
            |s| hasher.hash_one(s.entry().key()),
        ) {
            hashbrown::hash_table::Entry::Occupied(mut at) => {
                let old = at.get().entry();
                let stale = expired(old);
                if !stale && let Some(bytes) = in_place {
                    let room_stays = match ttl {
                        Ttl::Keep => true,
                        Ttl::Set(expires) => expires.is_some() == old.has_ttl(),
                    };
                    if room_stays && old.fits_in_place(bytes.len()) {
                        // SAFETY: write-locked (`&mut self`), only the table
                        // holds the entry, and the bytes keep its class.
                        unsafe {
                            old.write_in_place(bytes);
                            if let Ttl::Set(Some(ms)) = ttl {
                                old.set_expires(ms);
                            }
                        }
                        return Written::InPlace;
                    }
                }
                let expires = match ttl {
                    Ttl::Keep if stale => None,
                    Ttl::Keep => old.expires(),
                    Ttl::Set(e) => e,
                };
                let entry = make(key, expires);
                if !stale {
                    entry.set_access(old.access());
                }
                *at.get_mut() = Slot::new(entry, hash);
                self.ttl_replaced(old, entry);
                Written::Replaced(Taken::new(old, &self.tier))
            }
            hashbrown::hash_table::Entry::Vacant(place) => {
                let entry = make(key, if let Ttl::Set(e) = ttl { e } else { None });
                place.insert(Slot::new(entry, hash));
                if entry.has_ttl() {
                    self.ttl_push(entry);
                }
                Written::New
            }
        }
    }

    /// Puts `new` in the live entry's place if `check(old)` says so.
    pub fn swap(
        &mut self,
        key: &[u8],
        check: impl FnOnce(Entry) -> Option<Entry>,
    ) -> Option<Taken> {
        let hash = self.hash_of(key);
        let slot = self
            .table
            .find_mut(hash, |s| s.may_be(hash) && s.entry().has_key(key))?;
        let old = slot.entry();
        if expired(old) {
            return None;
        }
        let new = check(old)?;
        *slot = Slot::new(new, hash);
        self.ttl_replaced(old, new);
        Some(Taken::new(old, &self.tier))
    }

    /// `shard_map.rs:1207-1238`: in place only if it has a TTL and only the table holds it.
    pub fn set_expires(&mut self, key: &[u8], ms: u64) -> bool {
        let hash = self.hash_of(key);
        let Some(slot) = self
            .table
            .find_mut(hash, |s| s.may_be(hash) && s.entry().has_key(key))
        else {
            return false;
        };
        let old = slot.entry();
        if expired(old) {
            return false;
        }
        if old.has_ttl() && old.holders() == 1 {
            // SAFETY: write-locked, only the table holds the entry.
            unsafe { old.set_expires(ms) };
            return true;
        }
        let new = self.remade(old, Some(ms));
        *self.table.find_mut(hash, |s| s.entry() == old).unwrap() = Slot::new(new, hash);
        self.ttl_replaced(old, new);
        drop(Taken::new(old, &self.tier));
        true
    }

    /// `shard_map.rs:1242-1268`: always a new entry when the key had a TTL.
    pub fn persist(&mut self, key: &[u8]) -> bool {
        let hash = self.hash_of(key);
        let Some(slot) = self
            .table
            .find(hash, |s| s.may_be(hash) && s.entry().has_key(key))
        else {
            return false;
        };
        let old = slot.entry();
        if expired(old) || !old.has_ttl() {
            return false;
        }
        let new = self.remade(old, None);
        *self.table.find_mut(hash, |s| s.entry() == old).unwrap() = Slot::new(new, hash);
        self.ttl_replaced(old, new);
        drop(Taken::new(old, &self.tier));
        true
    }

    /// `Entry::remade`, the new entry owning its own extent ref.
    fn remade(&self, old: Entry, expires: Option<u64>) -> Entry {
        if let Some(room) = old.room() {
            self.tier.add_ref(room.ext);
        }
        old.remade(expires)
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<Taken> {
        let hash = self.hash_of(key);
        let at = self
            .table
            .find_entry(hash, |s| s.may_be(hash) && s.entry().has_key(key))
            .ok()?;
        let entry = at.remove().0.entry();
        if entry.has_ttl() {
            self.ttl_take(entry);
        }
        Some(Taken::new(entry, &self.tier))
    }

    pub fn clear(&mut self) {
        let tier = self.tier.clone();
        for s in self.table.drain() {
            drop(Taken::new(s.entry(), &tier));
        }
        self.ttl.clear();
    }

    pub fn len(&self) -> usize {
        self.table.len()
    }

    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    pub fn buckets(&self) -> usize {
        match self.table.capacity() {
            0 => 0,
            cap if cap < 8 => cap + 1,
            cap => (cap * 8 / 7).next_power_of_two(),
        }
    }

    pub fn ttl_bytes(&self) -> usize {
        self.ttl.capacity() * std::mem::size_of::<Entry>()
    }

    pub fn entries(&self) -> impl Iterator<Item = Entry> + '_ {
        self.table.iter().map(|s| s.entry())
    }
}

impl Drop for ShardMap {
    fn drop(&mut self) {
        self.clear();
    }
}
