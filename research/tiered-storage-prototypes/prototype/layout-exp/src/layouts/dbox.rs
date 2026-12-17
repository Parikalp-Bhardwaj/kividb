//! D (boxed side metadata): the map holds the hot bytes, or a box with the
//! `Meta` of a value that has been demoted. Hot keys that were never
//! demoted pay 16 bytes, as in PlainStore.

use super::{map_footprint, Map, Meta};
use crate::{Bytes, Demote, ExtentId, Footprint, Found, Layout, Tier};

pub enum DVal {
    Hot(Bytes),
    Tiered(Box<Meta>),
}

#[derive(Default)]
pub struct DBox {
    map: Map<DVal>,
    tiered: usize,
}

impl DBox {
    fn meta_mut(&mut self, key: &[u8]) -> Option<&mut Meta> {
        match self.map.get_mut(key)? {
            DVal::Tiered(m) => Some(m),
            DVal::Hot(_) => None,
        }
    }

    fn drop_val(&mut self, tier: &Tier, v: DVal) {
        if let DVal::Tiered(m) = v {
            m.release(tier);
            self.tiered -= 1;
        }
    }
}

impl Layout for DBox {
    const NAME: &'static str = "d-box";
    const EAGER_VERSION: bool = false;

    fn get(&self, tier: &Tier, key: &[u8]) -> Found {
        match self.map.get(key) {
            Some(DVal::Hot(b)) => Found::Hot(b.clone()),
            Some(DVal::Tiered(m)) => m.get(tier),
            None => Found::Absent,
        }
    }

    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, _: u64) {
        match self.map.get_mut(key) {
            Some(v) => {
                let old = std::mem::replace(v, DVal::Hot(bytes));
                self.drop_val(tier, old);
            }
            None => {
                self.map.insert(key.into(), DVal::Hot(bytes));
            }
        }
    }

    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool {
        match self.map.remove(key) {
            Some(v) => {
                self.drop_val(tier, v);
                true
            }
            None => false,
        }
    }

    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote> {
        match self.map.get(key)? {
            DVal::Hot(b) => Some(Demote::Dirty { bytes: b.clone(), ver: None }),
            DVal::Tiered(m) => m.demote_from(now, floor),
        }
    }

    fn install_cold(&mut self, key: &[u8], expect: &Bytes, ext: ExtentId, ver: u64) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        match v {
            DVal::Hot(b) if Bytes::ptr_eq(b, expect) => {
                *v = DVal::Tiered(Box::new(Meta::cold(ext, expect.len(), ver)));
                self.tiered += 1;
                true
            }
            DVal::Tiered(m) => m.install(expect, ext, ver),
            _ => false,
        }
    }

    fn drop_clean(&mut self, key: &[u8]) -> bool {
        self.meta_mut(key).is_some_and(|m| m.drop_clean())
    }

    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        self.meta_mut(key).is_some_and(|m| m.promote(tier, ext, bytes, keep_clean, now))
    }

    fn version(&self, key: &[u8]) -> Option<u64> {
        match self.map.get(key)? {
            DVal::Tiered(m) => Some(m.ver),
            DVal::Hot(_) => None,
        }
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        Some(match self.map.get(key)? {
            DVal::Tiered(m) => m.state(),
            DVal::Hot(_) => (false, false),
        })
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.map);
        Footprint {
            len,
            capacity,
            slot_bytes,
            side_len: self.tiered,
            side_capacity: self.tiered,
            side_slot_bytes: std::mem::size_of::<Meta>(),
            table_bytes,
            side_bytes: self.tiered * std::mem::size_of::<Meta>(),
        }
    }
}
