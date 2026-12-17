//! B (slab index): the map holds a 16-byte compact value, either the hot
//! bytes or the index of a `Meta` in a per-shard slab. Only values that
//! have been demoted (cold, clean copy, or promoted) have a `Meta`.

use super::{map_footprint, Map, Meta};
use crate::{Bytes, Demote, ExtentId, Footprint, Found, Layout, Tier};

pub enum BVal {
    Hot(Bytes),
    Meta(u32),
}

#[derive(Default)]
pub struct BSlab {
    map: Map<BVal>,
    metas: Vec<Meta>,
    free: Vec<u32>,
}

impl BSlab {
    fn new_meta(&mut self, m: Meta) -> u32 {
        match self.free.pop() {
            Some(i) => {
                self.metas[i as usize] = m;
                i
            }
            None => {
                self.metas.push(m);
                (self.metas.len() - 1) as u32
            }
        }
    }

    fn free_meta(&mut self, tier: &Tier, i: u32) {
        let m = std::mem::take(&mut self.metas[i as usize]);
        m.release(tier);
        self.free.push(i);
    }

    fn meta_mut(&mut self, key: &[u8]) -> Option<&mut Meta> {
        match self.map.get(key)? {
            BVal::Meta(i) => Some(&mut self.metas[*i as usize]),
            BVal::Hot(_) => None,
        }
    }
}

impl Layout for BSlab {
    const NAME: &'static str = "b-slab";
    const EAGER_VERSION: bool = false;

    fn get(&self, tier: &Tier, key: &[u8]) -> Found {
        match self.map.get(key) {
            Some(BVal::Hot(b)) => Found::Hot(b.clone()),
            Some(BVal::Meta(i)) => self.metas[*i as usize].get(tier),
            None => Found::Absent,
        }
    }

    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, _: u64) {
        match self.map.get_mut(key) {
            Some(v) => {
                if let BVal::Meta(i) = std::mem::replace(v, BVal::Hot(bytes)) {
                    self.free_meta(tier, i);
                }
            }
            None => {
                self.map.insert(key.into(), BVal::Hot(bytes));
            }
        }
    }

    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool {
        match self.map.remove(key) {
            Some(BVal::Meta(i)) => self.free_meta(tier, i),
            Some(BVal::Hot(_)) => {}
            None => return false,
        }
        true
    }

    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote> {
        match self.map.get(key)? {
            BVal::Hot(b) => Some(Demote::Dirty { bytes: b.clone(), ver: None }),
            BVal::Meta(i) => self.metas[*i as usize].demote_from(now, floor),
        }
    }

    fn install_cold(&mut self, key: &[u8], expect: &Bytes, ext: ExtentId, ver: u64) -> bool {
        match self.map.get(key) {
            Some(BVal::Hot(b)) if Bytes::ptr_eq(b, expect) => {
                let i = self.new_meta(Meta::cold(ext, expect.len(), ver));
                *self.map.get_mut(key).unwrap() = BVal::Meta(i);
                true
            }
            Some(BVal::Meta(i)) => {
                let i = *i;
                self.metas[i as usize].install(expect, ext, ver)
            }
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
            BVal::Meta(i) => Some(self.metas[*i as usize].ver),
            BVal::Hot(_) => None,
        }
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        Some(match self.map.get(key)? {
            BVal::Meta(i) => self.metas[*i as usize].state(),
            BVal::Hot(_) => (false, false),
        })
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.map);
        Footprint {
            len,
            capacity,
            slot_bytes,
            side_len: self.metas.len() - self.free.len(),
            side_capacity: self.metas.capacity(),
            side_slot_bytes: std::mem::size_of::<Meta>(),
            table_bytes,
            side_bytes: self.metas.capacity() * std::mem::size_of::<Meta>() + self.free.capacity() * 4,
        }
    }
}
