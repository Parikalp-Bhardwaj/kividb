// Adapted from KiviDB cb78c223 (AGPL-3.0-only), changed 2026-12-15; see LICENSE and NOTICE.
//! KiviDB's entry block and 8-byte slot (KiviDB `src/store/entry.rs`),
//! reproduced with its unsafe code, which the layout needs, plus a `COLD`
//! form and a tier room behind the `HAS_TIER` flag bit.
//!
//! ```text
//! 0   u32  holders (low 22 bits) | form (top 8)       entry.rs:11-23, :96-111
//! 4   u32  access word
//! 8   u8   key length, or 255: u32 length follows the rooms
//! 9   u8   flags: HAS_TTL | HAS_TIER
//! 10  u16  length of an inline string
//! 12  [u32 position, u64 expiry]   only with HAS_TTL   entry.rs:113-122
//!     [u32 extent, u32 word]       only with HAS_TIER  (new)
//!     [u32 key length]             only for a long key
//!     key bytes, then an inline string's bytes (INLINE) or nothing (COLD)
//! ```
//!
//! The tier room's word is the value length in a COLD entry and the
//! promotion tick in an INLINE entry that keeps a clean copy on disk.
//! `WHOLE` entries (values that do not fit inline, collections) are not
//! reproduced: every string here must fit inline.

use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering, fence};

use crate::slab;
use crate::tier::{ExtentId, Tier};

#[repr(C)]
struct Header {
    word: AtomicU32,
    lru: AtomicU32,
    klen: u8,
    flags: u8,
    vlen: u16,
}

const HEADER: usize = std::mem::size_of::<Header>();
const _: () = assert!(HEADER == 12);

const FORM_SHIFT: u32 = 24;
const HOLDERS: u32 = (1 << 22) - 1;
const MAX_HOLDERS: u32 = 1 << 21;

pub const INLINE: u32 = 1;
pub const COLD: u32 = 3;

const HAS_TTL: u8 = 1;
const HAS_TIER: u8 = 2;
const TTL_ROOM: usize = 12;
const POS_AT: usize = HEADER;
const EXPIRES_AT: usize = HEADER + 4;
const _: () = assert!(EXPIRES_AT % 8 == 0);
pub const TIER_ROOM: usize = 8;
const LONG_KEY: u8 = u8::MAX;
#[cfg(loom)]
const ALIGN: usize = 16;
pub const INLINE_MAX: usize = 4096;

/// False in `native-ram`: every tier term below folds to zero.
pub const TIERED: bool = cfg!(feature = "tier");

#[inline(always)]
const fn tier_at(ttl: bool) -> usize {
    HEADER + TTL_ROOM * ttl as usize
}

#[inline(always)]
const fn long_len_at(ttl: bool, tier: bool) -> usize {
    tier_at(ttl) + TIER_ROOM * (TIERED && tier) as usize
}

#[inline(always)]
const fn key_at(klen: usize, ttl: bool, tier: bool) -> usize {
    long_len_at(ttl, tier) + 4 * (klen >= LONG_KEY as usize) as usize
}

#[inline]
fn inline_size(klen: usize, vlen: usize, ttl: bool, tier: bool) -> usize {
    key_at(klen, ttl, tier) + klen + vlen
}

pub fn fits_inline(klen: usize, vlen: usize, ttl: bool, tier: bool) -> bool {
    vlen <= u16::MAX as usize && inline_size(klen, vlen, ttl, tier) <= INLINE_MAX
}

#[cfg(not(loom))]
fn allocate(size: usize) -> NonNull<u8> {
    slab::alloc(slab::class_of(size).expect("inline entries fit a slab"))
}

#[cfg(not(loom))]
unsafe fn deallocate(at: NonNull<u8>, size: usize) {
    // SAFETY: as the caller promises.
    unsafe { slab::free(at, slab::class_of(size).unwrap()) }
}

#[cfg(loom)]
fn allocate(size: usize) -> NonNull<u8> {
    let layout = std::alloc::Layout::from_size_align(size, ALIGN).unwrap();
    // SAFETY: never zero-sized.
    NonNull::new(unsafe { std::alloc::alloc(layout) }).unwrap()
}

#[cfg(loom)]
unsafe fn deallocate(at: NonNull<u8>, size: usize) {
    let layout = std::alloc::Layout::from_size_align(size, ALIGN).unwrap();
    // SAFETY: as the caller promises.
    unsafe { std::alloc::dealloc(at.as_ptr(), layout) }
}

/// What the tier room holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    pub ext: ExtentId,
    pub word: u32,
}

/// An entry's address. Copying it takes no hold.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Entry(NonNull<Header>);

// SAFETY: shared only under a shard lock or a hold, as in KiviDB.
unsafe impl Send for Entry {}
unsafe impl Sync for Entry {}

impl Entry {
    pub fn inline(key: &[u8], bytes: &[u8], expires: Option<u64>, room: Option<Room>) -> Entry {
        let (klen, ttl) = (key.len(), expires.is_some());
        let tier = room.is_some();
        assert!(
            fits_inline(klen, bytes.len(), ttl, tier),
            "only inline strings"
        );
        let size = inline_size(klen, bytes.len(), ttl, tier);
        let at = Self::begin(key, size, INLINE, bytes.len(), expires, room);
        // SAFETY: the block has room for the bytes after the key.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                (at.as_ptr() as *mut u8).add(key_at(klen, ttl, tier) + klen),
                bytes.len(),
            );
        }
        Entry(at)
    }

    pub fn cold(key: &[u8], room: Room, expires: Option<u64>) -> Entry {
        assert!(TIERED);
        let size = key_at(key.len(), expires.is_some(), true) + key.len();
        Entry(Self::begin(key, size, COLD, 0, expires, Some(room)))
    }

    fn begin(
        key: &[u8],
        size: usize,
        form: u32,
        vlen: usize,
        expires: Option<u64>,
        room: Option<Room>,
    ) -> NonNull<Header> {
        let klen = key.len();
        let ttl = expires.is_some();
        let tier = room.is_some();
        assert!(!tier || TIERED);
        let at = allocate(size).cast::<Header>();
        // SAFETY: `size` covers header, rooms, long key length and key; the
        // block is 16-aligned and nobody else's.
        unsafe {
            at.as_ptr().write(Header {
                word: AtomicU32::new(1 | form << FORM_SHIFT),
                lru: AtomicU32::new(0),
                klen: klen.min(LONG_KEY as usize) as u8,
                flags: if ttl { HAS_TTL } else { 0 } | if tier { HAS_TIER } else { 0 },
                vlen: vlen as u16,
            });
            let base = at.as_ptr() as *mut u8;
            if let Some(ms) = expires {
                base.add(POS_AT).cast::<u32>().write(0);
                base.add(EXPIRES_AT).cast::<u64>().write(ms);
            }
            if let Some(r) = room {
                base.add(tier_at(ttl)).cast::<u32>().write(r.ext);
                base.add(tier_at(ttl) + 4).cast::<u32>().write(r.word);
            }
            if klen >= LONG_KEY as usize {
                base.add(long_len_at(ttl, tier))
                    .cast::<u32>()
                    .write_unaligned(klen as u32);
            }
            std::ptr::copy_nonoverlapping(key.as_ptr(), base.add(key_at(klen, ttl, tier)), klen);
        }
        at
    }

    #[inline(always)]
    fn header(&self) -> &Header {
        // SAFETY: the entry lives (a shard lock or a hold).
        unsafe { self.0.as_ref() }
    }

    #[inline(always)]
    fn base(self) -> *const u8 {
        self.0.as_ptr() as *const u8
    }

    #[inline(always)]
    pub fn form(self) -> u32 {
        self.header().word.load(Ordering::Relaxed) >> FORM_SHIFT
    }

    #[inline(always)]
    pub fn is_cold(self) -> bool {
        TIERED && self.form() == COLD
    }

    #[inline(always)]
    pub fn has_ttl(self) -> bool {
        self.header().flags & HAS_TTL != 0
    }

    #[inline(always)]
    pub fn has_tier(self) -> bool {
        TIERED && self.header().flags & HAS_TIER != 0
    }

    #[inline(always)]
    fn klen(self) -> usize {
        let short = self.header().klen;
        if short == LONG_KEY {
            // SAFETY: a long key's length follows the rooms.
            unsafe {
                self.base()
                    .add(long_len_at(self.has_ttl(), self.has_tier()))
                    .cast::<u32>()
                    .read_unaligned() as usize
            }
        } else {
            short as usize
        }
    }

    #[inline(always)]
    fn key_start(self) -> usize {
        key_at(self.klen(), self.has_ttl(), self.has_tier())
    }

    #[inline(always)]
    pub fn key<'a>(self) -> &'a [u8] {
        // SAFETY: `klen` bytes of key, never written again.
        unsafe { std::slice::from_raw_parts(self.base().add(self.key_start()), self.klen()) }
    }

    #[inline(always)]
    pub fn has_key(self, key: &[u8]) -> bool {
        let mine = self.key();
        let n = key.len();
        if mine.len() != n {
            return false;
        }
        if (8..=16).contains(&n) {
            let word = |s: &[u8], at: usize| u64::from_ne_bytes(s[at..at + 8].try_into().unwrap());
            return word(mine, 0) == word(key, 0) && word(mine, n - 8) == word(key, n - 8);
        }
        mine == key
    }

    /// An inline string's bytes.
    #[inline(always)]
    pub fn bytes<'a>(self) -> &'a [u8] {
        debug_assert_eq!(self.form(), INLINE);
        let vlen = self.header().vlen as usize;
        // SAFETY: `vlen` bytes follow the key; written only in place, under
        // the write lock with no other hold.
        unsafe { std::slice::from_raw_parts(self.base().add(self.key_start() + self.klen()), vlen) }
    }

    pub fn room(self) -> Option<Room> {
        if !self.has_tier() {
            return None;
        }
        let at = tier_at(self.has_ttl());
        // SAFETY: an entry with HAS_TIER has its room at `tier_at`, 4-aligned.
        unsafe {
            Some(Room {
                ext: self.base().add(at).cast::<u32>().read(),
                word: self.base().add(at + 4).cast::<u32>().read(),
            })
        }
    }

    /// The value's length: inline, or kept in a cold entry's room.
    pub fn value_len(self) -> usize {
        if self.is_cold() {
            self.room().unwrap().word as usize
        } else {
            self.header().vlen as usize
        }
    }

    #[inline(always)]
    pub fn expires(self) -> Option<u64> {
        if self.has_ttl() {
            // SAFETY: an entry with a time to live has it at EXPIRES_AT.
            Some(unsafe { self.base().add(EXPIRES_AT).cast::<u64>().read() })
        } else {
            None
        }
    }

    /// # Safety
    /// Has a time to live, the shard is write-locked, and the table's is the only hold.
    pub unsafe fn set_expires(self, ms: u64) {
        debug_assert!(self.has_ttl() && self.holders() == 1);
        // SAFETY: as the caller promises.
        unsafe { (self.base().add(EXPIRES_AT) as *mut u64).write(ms) };
    }

    fn pos_cell(&self) -> &AtomicU32 {
        debug_assert!(self.has_ttl());
        // SAFETY: made in `begin`, 4-aligned.
        unsafe { &*self.base().add(POS_AT).cast::<AtomicU32>() }
    }

    pub fn pos(self) -> usize {
        self.pos_cell().load(Ordering::Relaxed) as usize
    }

    pub fn set_pos(self, pos: usize) {
        self.pos_cell().store(pos as u32, Ordering::Relaxed);
    }

    pub fn access(self) -> u32 {
        self.header().lru.load(Ordering::Relaxed)
    }

    pub fn set_access(self, word: u32) {
        self.header().lru.store(word, Ordering::Relaxed);
    }

    /// A new entry with this key and value and `expires` for its TTL
    /// (`entry.rs:459-468`). The caller gives the new entry its own extent ref.
    pub fn remade(self, expires: Option<u64>) -> Entry {
        let new = if self.is_cold() {
            Entry::cold(self.key(), self.room().unwrap(), expires)
        } else {
            Entry::inline(self.key(), self.bytes(), expires, self.room())
        };
        new.set_access(self.access());
        new
    }

    /// `entry.rs:513-524`, plus: an entry with a tier room is never written
    /// in place, so a write always drops the clean copy with the old block.
    #[inline]
    pub fn fits_in_place(self, vlen: usize) -> bool {
        if self.form() != INLINE || self.has_tier() || self.holders() != 1 {
            return false;
        }
        let (klen, ttl) = (self.klen(), self.has_ttl());
        let now = inline_size(klen, self.header().vlen as usize, ttl, false);
        slab::class_of(inline_size(klen, vlen, ttl, false)) == slab::class_of(now)
    }

    /// # Safety
    /// The shard is write-locked and `fits_in_place(bytes.len())`.
    pub unsafe fn write_in_place(self, bytes: &[u8]) {
        debug_assert!(self.fits_in_place(bytes.len()));
        // SAFETY: only the table holds the entry; the class has room.
        unsafe {
            let base = self.0.as_ptr() as *mut u8;
            let at = self.key_start() + self.klen();
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), base.add(at), bytes.len());
            std::ptr::addr_of_mut!((*self.0.as_ptr()).vlen).write(bytes.len() as u16);
        }
    }

    pub fn size(self) -> usize {
        let (klen, ttl, tier) = (self.klen(), self.has_ttl(), self.has_tier());
        if self.is_cold() {
            key_at(klen, ttl, true) + klen
        } else {
            inline_size(klen, self.header().vlen as usize, ttl, tier)
        }
    }

    pub fn block_bytes(self) -> usize {
        slab::class_of(self.size()).map_or(self.size(), slab::block_size)
    }

    #[inline]
    pub fn holders(self) -> u32 {
        self.header().word.load(Ordering::Acquire) & HOLDERS
    }

    /// The entry must live: a shard lock or a hold.
    #[inline]
    pub fn retain(self) {
        let before = self.header().word.fetch_add(1, Ordering::Relaxed) & HOLDERS;
        if before >= MAX_HOLDERS {
            std::process::abort();
        }
    }

    /// Lets go of one hold. The last frees the block and returns the
    /// extent whose ref the entry owned, for the caller to release.
    ///
    /// # Safety
    /// The caller has a hold and does not use the entry again.
    #[must_use]
    pub unsafe fn release(self) -> Option<ExtentId> {
        let before = self.header().word.fetch_sub(1, Ordering::Release);
        if before & HOLDERS != 1 {
            return None;
        }
        fence(Ordering::Acquire);
        let ext = self.room().map(|r| r.ext);
        let size = self.size();
        // SAFETY: the last hold; the block came from `allocate(size)`.
        unsafe { deallocate(self.0.cast(), size) };
        ext
    }
}

/// A hold: key, value, TTL and room stay as they are while it lives.
pub struct EntryRef {
    entry: Entry,
    tier: Arc<Tier>,
}

impl EntryRef {
    /// # Safety
    /// The entry lives: the caller holds its shard.
    pub unsafe fn new(entry: Entry, tier: &Arc<Tier>) -> Self {
        entry.retain();
        EntryRef {
            entry,
            tier: tier.clone(),
        }
    }

    pub fn entry(&self) -> Entry {
        self.entry
    }

    pub fn id(&self) -> usize {
        self.entry.0.as_ptr() as usize
    }

    pub fn is(&self, entry: Entry) -> bool {
        self.entry == entry
    }
}

impl Drop for EntryRef {
    fn drop(&mut self) {
        // SAFETY: this is a hold.
        if let Some(ext) = unsafe { self.entry.release() } {
            self.tier.release(ext);
        }
    }
}

/// The table's hold on an entry it let go of: freed (and its extent ref
/// released) when dropped, best after unlocking.
pub struct Taken {
    entry: Entry,
    tier: Arc<Tier>,
}

impl Taken {
    pub fn new(entry: Entry, tier: &Arc<Tier>) -> Self {
        Taken {
            entry,
            tier: tier.clone(),
        }
    }

    pub fn entry(&self) -> Entry {
        self.entry
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        // SAFETY: the table's hold, given to this.
        if let Some(ext) = unsafe { self.entry.release() } {
            self.tier.release(ext);
        }
    }
}

/// `entry.rs:1104-1194`: address in the low 48 bits, a 4-bit size hint and
/// a 12-bit hash fragment on top.
#[derive(Clone, Copy)]
pub struct Slot(u64);

const ADDRESS_BITS: u32 = 48;
const ADDRESS: u64 = (1 << ADDRESS_BITS) - 1;
const HINT_LINES: [u8; 16] = [1, 1, 2, 3, 4, 5, 6, 8, 10, 12, 16, 20, 24, 32, 48, 64];
const PREFETCH_LINES: usize = 8;

impl Slot {
    #[inline]
    fn fragment(hash: u64) -> u64 {
        (hash >> 32) & 0xfff
    }

    pub fn new(entry: Entry, hash: u64) -> Slot {
        let at = entry.0.as_ptr().expose_provenance() as u64;
        assert_eq!(at & !ADDRESS, 0, "an entry above 2^48");
        let lines = entry.size().div_ceil(64);
        let hint = HINT_LINES
            .iter()
            .position(|&l| l as usize >= lines)
            .unwrap_or(15) as u64;
        Slot(at | Self::fragment(hash) << 52 | hint << ADDRESS_BITS)
    }

    #[inline(always)]
    pub fn entry(self) -> Entry {
        // SAFETY: made from an entry's address, never zero.
        Entry(unsafe {
            NonNull::new_unchecked(std::ptr::with_exposed_provenance_mut::<Header>(
                (self.0 & ADDRESS) as usize,
            ))
        })
    }

    #[inline(always)]
    pub fn hash_part(self) -> u64 {
        (self.0 >> 52) << 32
    }

    #[inline(always)]
    pub fn may_be(self, hash: u64) -> bool {
        if self.0 >> 52 != Self::fragment(hash) {
            return false;
        }
        let lines = HINT_LINES[((self.0 >> ADDRESS_BITS) & 0xf) as usize] as usize;
        prefetch((self.0 & ADDRESS) as *const u8, lines.min(PREFETCH_LINES));
        true
    }
}

#[inline(always)]
fn prefetch(at: *const u8, lines: usize) {
    #[cfg(all(target_arch = "x86_64", not(loom)))]
    for line in 0..lines {
        // SAFETY: a prefetch reads nothing and faults on nothing.
        unsafe {
            std::arch::x86_64::_mm_prefetch(
                at.wrapping_add(line * 64) as *const i8,
                std::arch::x86_64::_MM_HINT_T0,
            )
        };
    }
    #[cfg(all(target_arch = "aarch64", not(loom)))]
    for line in 0..lines {
        // SAFETY: as above.
        unsafe {
            std::arch::asm!(
                "prfm pldl1keep, [{0}]",
                in(reg) at.wrapping_add(line * 64),
                options(nostack, readonly, preserves_flags)
            )
        };
    }
    #[cfg(any(loom, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    let _ = (at, lines);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(klen: usize, vlen: usize, ttl: bool, tier: bool) -> usize {
        slab::block_size(slab::class_of(inline_size(klen, vlen, ttl, tier)).unwrap())
    }

    #[test]
    fn sizes_match_kividb_arithmetic() {
        // COMPACT-ENTRY-RESEARCH.md 1.4: 16-byte key.
        assert_eq!(block(16, 100, false, false), 128);
        assert_eq!(block(16, 128, false, false), 160);
        assert_eq!(block(16, 1024, false, false), 1056);
        if TIERED {
            assert_eq!(block(16, 128, false, true), 176);
            assert_eq!(key_at(16, false, true) + 16, 36);
            assert_eq!(key_at(16, true, true) + 16, 48);
        }
    }
}
