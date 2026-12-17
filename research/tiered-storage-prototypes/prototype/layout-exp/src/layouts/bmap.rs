//! B (keyed side map): hot values in a map exactly like PlainStore's; the
//! metadata of values that have been demoted in a second map, keyed by the
//! key again. A cold key is only in the side map; a promoted one is in both.
//! A GET that misses the hot map looks in the side map; a SET removes any
//! side entry, so it probes the side map whenever that is not empty.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::{in_floor, map_footprint, Map};
use crate::{Bytes, Capture, Demote, ExtentId, Footprint, Found, Layout, Tier};

#[derive(Default)]
pub struct Side {
    pub ext: Option<ExtentId>,
    pub len: u32,
    pub at: u32,
    pub ver: u64,
    pub missed: AtomicBool,
}

#[derive(Default)]
pub struct BMap {
    hot: Map<Bytes>,
    side: Map<Side>,
}

impl BMap {
    fn drop_side(&mut self, tier: &Tier, key: &[u8]) -> bool {
        if self.side.is_empty() {
            return false;
        }
        match self.side.remove(key) {
            Some(m) => {
                if let Some(ext) = m.ext {
                    tier.release(ext);
                }
                true
            }
            None => false,
        }
    }
}

impl Layout for BMap {
    const NAME: &'static str = "b-map";
    const EAGER_VERSION: bool = false;

    fn get(&self, tier: &Tier, key: &[u8]) -> Found {
        if let Some(b) = self.hot.get(key) {
            return Found::Hot(b.clone());
        }
        if self.side.is_empty() {
            return Found::Absent;
        }
        match self.side.get(key) {
            Some(m) => {
                let ext = m.ext.expect("a cold value has an extent");
                tier.add_ref(ext);
                m.missed.store(true, Relaxed);
                Found::Cold(Capture { ext, ver: m.ver, len: m.len })
            }
            None => Found::Absent,
        }
    }

    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, _: u64) {
        match self.hot.get_mut(key) {
            Some(old) => *old = bytes,
            None => {
                self.hot.insert(key.into(), bytes);
            }
        }
        self.drop_side(tier, key);
    }

    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool {
        let hot = self.hot.remove(key).is_some();
        self.drop_side(tier, key) || hot
    }

    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote> {
        let bytes = self.hot.get(key)?;
        Some(match self.side.get(key) {
            None => Demote::Dirty { bytes: bytes.clone(), ver: None },
            Some(m) if in_floor(m.at, now, floor) => return None,
            Some(m) if m.ext.is_some() => Demote::Clean,
            Some(m) => Demote::Dirty { bytes: bytes.clone(), ver: Some(m.ver) },
        })
    }

    fn install_cold(&mut self, key: &[u8], expect: &Bytes, ext: ExtentId, ver: u64) -> bool {
        if !self.hot.get(key).is_some_and(|b| Bytes::ptr_eq(b, expect)) {
            return false;
        }
        match self.side.get_mut(key) {
            Some(m) if m.ext.is_some() || m.ver != ver => return false,
            Some(m) => {
                m.ext = Some(ext);
                m.at = 0;
            }
            None => {
                let m = Side { ext: Some(ext), len: expect.len() as u32, ver, ..Side::default() };
                self.side.insert(key.into(), m);
            }
        }
        self.hot.remove(key);
        true
    }

    fn drop_clean(&mut self, key: &[u8]) -> bool {
        match self.side.get_mut(key) {
            Some(m) if m.ext.is_some() && self.hot.contains_key(key) => {
                m.at = 0;
                self.hot.remove(key);
                true
            }
            _ => false,
        }
    }

    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        if self.hot.contains_key(key) {
            return false;
        }
        let Some(m) = self.side.get_mut(key) else {
            return false;
        };
        if m.ext != Some(ext) {
            return false;
        }
        if !keep_clean {
            tier.release(ext);
            m.ext = None;
        }
        m.at = now;
        m.missed.store(false, Relaxed);
        self.hot.insert(key.into(), bytes);
        true
    }

    fn version(&self, key: &[u8]) -> Option<u64> {
        self.side.get(key).map(|m| m.ver)
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        let hot = self.hot.contains_key(key);
        match self.side.get(key) {
            Some(m) => Some((!hot, m.ext.is_some())),
            None if hot => Some((false, false)),
            None => None,
        }
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.hot);
        let (side_len, side_capacity, side_slot_bytes, side_bytes) = map_footprint(&self.side);
        // A promoted key is in both maps; count it once.
        let both = self.side.keys().filter(|k| self.hot.contains_key(*k)).count();
        Footprint {
            len: len + side_len - both,
            capacity,
            slot_bytes,
            side_len,
            side_capacity,
            side_slot_bytes,
            table_bytes,
            side_bytes,
        }
    }
}
