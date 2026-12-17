//! PlainStore's map: no tiering at all. The floor every layout is compared to.

use super::{map_footprint, Map};
use crate::{Bytes, Demote, ExtentId, Footprint, Found, Layout, Tier};

#[derive(Default)]
pub struct Plain {
    map: Map<Bytes>,
}

impl Layout for Plain {
    const NAME: &'static str = "plain";
    const EAGER_VERSION: bool = false;
    const TIERED: bool = false;

    fn get(&self, _: &Tier, key: &[u8]) -> Found {
        match self.map.get(key) {
            Some(b) => Found::Hot(b.clone()),
            None => Found::Absent,
        }
    }

    fn set(&mut self, _: &Tier, key: &[u8], bytes: Bytes, _: u64) {
        match self.map.get_mut(key) {
            Some(old) => *old = bytes,
            None => {
                self.map.insert(key.into(), bytes);
            }
        }
    }

    fn del(&mut self, _: &Tier, key: &[u8]) -> bool {
        self.map.remove(key).is_some()
    }

    fn demote_from(&self, _: &[u8], _: u32, _: u32) -> Option<Demote> {
        None
    }

    fn install_cold(&mut self, _: &[u8], _: &Bytes, _: ExtentId, _: u64) -> bool {
        false
    }

    fn drop_clean(&mut self, _: &[u8]) -> bool {
        false
    }

    fn promote(&mut self, _: &Tier, _: &[u8], _: ExtentId, _: Bytes, _: bool, _: u32) -> bool {
        false
    }

    fn version(&self, _: &[u8]) -> Option<u64> {
        None
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        self.map.get(key).map(|_| (false, false))
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.map);
        Footprint { len, capacity, slot_bytes, table_bytes, ..Footprint::default() }
    }
}
