//! A-min: the shared hot/cold entry of A with only what architecture C
//! needs. `id` and `entry_pins` go (they serve the entry-pin variant only),
//! the promotion time becomes a u32 tick (0 = not promoted).

use std::sync::atomic::AtomicBool;

use super::a::Val;
use super::{in_floor, map_footprint, Map};
use crate::{Bytes, Demote, ExtentId, Footprint, Found, Layout, Tier};

pub struct Entry {
    pub val: Val,
    pub ver: u64,
    pub at: u32,
    pub missed: AtomicBool,
}

#[derive(Default)]
pub struct AMin {
    map: Map<Entry>,
}

impl Layout for AMin {
    const NAME: &'static str = "a-min";
    const EAGER_VERSION: bool = true;

    fn get(&self, tier: &Tier, key: &[u8]) -> Found {
        match self.map.get(key) {
            Some(e) => e.val.get(tier, e.ver, &e.missed),
            None => Found::Absent,
        }
    }

    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, ver: u64) {
        let val = Val::Hot { bytes, clean: None };
        match self.map.get_mut(key) {
            Some(e) => {
                if let Some(ext) = e.val.extent() {
                    tier.release(ext);
                }
                e.ver = ver;
                e.at = 0;
                e.missed = AtomicBool::new(false);
                e.val = val;
            }
            None => {
                let e = Entry { val, ver, at: 0, missed: AtomicBool::new(false) };
                self.map.insert(key.into(), e);
            }
        }
    }

    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool {
        let Some(e) = self.map.remove(key) else {
            return false;
        };
        if let Some(ext) = e.val.extent() {
            tier.release(ext);
        }
        true
    }

    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote> {
        let e = self.map.get(key)?;
        e.val.demote_from(e.ver, in_floor(e.at, now, floor))
    }

    fn install_cold(&mut self, key: &[u8], _: &Bytes, ext: ExtentId, ver: u64) -> bool {
        let Some(e) = self.map.get_mut(key) else {
            return false;
        };
        let done = e.val.install(e.ver, ext, ver);
        if done {
            e.at = 0;
            e.missed = AtomicBool::new(false);
        }
        done
    }

    fn drop_clean(&mut self, key: &[u8]) -> bool {
        let Some(e) = self.map.get_mut(key) else {
            return false;
        };
        let done = e.val.drop_clean();
        if done {
            e.at = 0;
        }
        done
    }

    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        let Some(e) = self.map.get_mut(key) else {
            return false;
        };
        let done = e.val.promote(tier, ext, bytes, keep_clean);
        if done {
            e.at = now;
            e.missed = AtomicBool::new(false);
        }
        done
    }

    fn version(&self, key: &[u8]) -> Option<u64> {
        self.map.get(key).map(|e| e.ver)
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        self.map.get(key).map(|e| e.val.state())
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.map);
        Footprint { len, capacity, slot_bytes, table_bytes, ..Footprint::default() }
    }
}
