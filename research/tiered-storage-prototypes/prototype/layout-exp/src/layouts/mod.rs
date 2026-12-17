//! The candidate layouts. `a` is today's prototype entry; the others are
//! the compact candidates of COMPACT-ENTRY-RESEARCH.md.

pub mod a;
pub mod amin;
pub mod bmap;
pub mod bslab;
pub mod cenum;
pub mod dbox;
pub mod dsplit;
pub mod plain;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use crate::hash::FxBuild;
use crate::{Bytes, Capture, Demote, ExtentId, Found, Tier};

pub type Map<V> = HashMap<Box<[u8]>, V, FxBuild>;

/// `(len, capacity, slot bytes, table bytes)`. hashbrown keeps 7/8 of its
/// buckets usable from 8 buckets up, and one control byte per bucket plus
/// a group's worth more.
pub fn map_footprint<V>(m: &Map<V>) -> (usize, usize, usize, usize) {
    let slot = std::mem::size_of::<(Box<[u8]>, V)>();
    let cap = m.capacity();
    let buckets = match cap {
        0 => 0,
        c if c < 7 => (c + 1).next_power_of_two(),
        c => c / 7 * 8,
    };
    let table = if buckets == 0 { 0 } else { buckets * (slot + 1) + 16 };
    (m.len(), cap, slot, table)
}

/// Whether a value promoted at `at` is still inside its promotion floor.
/// Tick 0 means "not promoted".
pub fn in_floor(at: u32, now: u32, floor: u32) -> bool {
    at != 0 && at.saturating_add(floor) > now
}

/// What a lazily versioned value keeps once it has a version: the version,
/// its extent (cold value or clean copy), its hot bytes if it has any, and
/// promotion metadata. `hot == None` means cold, and then `ext` is set.
#[derive(Default)]
pub struct Meta {
    pub hot: Option<Bytes>,
    pub ext: Option<ExtentId>,
    pub len: u32,
    pub at: u32,
    pub ver: u64,
    pub missed: AtomicBool,
}

impl Meta {
    pub fn cold(ext: ExtentId, len: usize, ver: u64) -> Meta {
        Meta {
            ext: Some(ext),
            len: len as u32,
            ver,
            ..Meta::default()
        }
    }

    pub fn get(&self, tier: &Tier) -> Found {
        match &self.hot {
            Some(b) => Found::Hot(b.clone()),
            None => {
                let ext = self.ext.expect("a cold value has an extent");
                tier.add_ref(ext);
                self.missed.store(true, Relaxed);
                Found::Cold(Capture { ext, ver: self.ver, len: self.len })
            }
        }
    }

    pub fn demote_from(&self, now: u32, floor: u32) -> Option<Demote> {
        let bytes = self.hot.as_ref()?;
        if in_floor(self.at, now, floor) {
            return None;
        }
        Some(match self.ext {
            Some(_) => Demote::Clean,
            None => Demote::Dirty { bytes: bytes.clone(), ver: Some(self.ver) },
        })
    }

    /// A promoted value without a clean copy, demoted again: same version.
    pub fn install(&mut self, expect: &Bytes, ext: ExtentId, ver: u64) -> bool {
        let same = matches!(&self.hot, Some(b) if Bytes::ptr_eq(b, expect));
        if !same || self.ext.is_some() || self.ver != ver {
            return false;
        }
        self.hot = None;
        self.ext = Some(ext);
        self.at = 0;
        true
    }

    pub fn drop_clean(&mut self) -> bool {
        if self.hot.is_none() || self.ext.is_none() {
            return false;
        }
        self.hot = None;
        self.at = 0;
        true
    }

    pub fn promote(&mut self, tier: &Tier, ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        if self.hot.is_some() || self.ext != Some(ext) {
            return false;
        }
        self.hot = Some(bytes);
        if !keep_clean {
            tier.release(ext);
            self.ext = None;
        }
        self.at = now;
        self.missed.store(false, Relaxed);
        true
    }

    pub fn release(&self, tier: &Tier) {
        if let Some(ext) = self.ext {
            tier.release(ext);
        }
    }

    pub fn state(&self) -> (bool, bool) {
        (self.hot.is_none(), self.ext.is_some())
    }
}
