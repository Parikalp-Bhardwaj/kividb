//! C (tagged enum, inline cold locator): one enum in the map. A plain hot
//! value is just its bytes; a promoted value adds its version, clean copy
//! and promotion tick; a cold value is its locator, version and ghost bit.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::{in_floor, map_footprint, Map};
use crate::{Bytes, Capture, Demote, ExtentId, Footprint, Found, Layout, Tier};

pub enum CVal {
    Hot(Bytes),
    Promoted { bytes: Bytes, clean: Option<ExtentId>, at: u32, ver: u64 },
    Cold { ext: ExtentId, len: u32, ver: u64, missed: AtomicBool },
}

impl CVal {
    fn extent(&self) -> Option<ExtentId> {
        match *self {
            CVal::Hot(_) => None,
            CVal::Promoted { clean, .. } => clean,
            CVal::Cold { ext, .. } => Some(ext),
        }
    }
}

#[derive(Default)]
pub struct CEnum {
    map: Map<CVal>,
}

impl Layout for CEnum {
    const NAME: &'static str = "c-enum";
    const EAGER_VERSION: bool = false;

    fn get(&self, tier: &Tier, key: &[u8]) -> Found {
        match self.map.get(key) {
            Some(CVal::Hot(b)) | Some(CVal::Promoted { bytes: b, .. }) => Found::Hot(b.clone()),
            Some(&CVal::Cold { ext, len, ver, ref missed }) => {
                tier.add_ref(ext);
                missed.store(true, Relaxed);
                Found::Cold(Capture { ext, ver, len })
            }
            None => Found::Absent,
        }
    }

    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, _: u64) {
        match self.map.get_mut(key) {
            Some(v) => {
                if let Some(ext) = v.extent() {
                    tier.release(ext);
                }
                *v = CVal::Hot(bytes);
            }
            None => {
                self.map.insert(key.into(), CVal::Hot(bytes));
            }
        }
    }

    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool {
        let Some(v) = self.map.remove(key) else {
            return false;
        };
        if let Some(ext) = v.extent() {
            tier.release(ext);
        }
        true
    }

    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote> {
        match self.map.get(key)? {
            CVal::Hot(b) => Some(Demote::Dirty { bytes: b.clone(), ver: None }),
            CVal::Promoted { at, .. } if in_floor(*at, now, floor) => None,
            CVal::Promoted { clean: Some(_), .. } => Some(Demote::Clean),
            CVal::Promoted { bytes, ver, .. } => Some(Demote::Dirty { bytes: bytes.clone(), ver: Some(*ver) }),
            CVal::Cold { .. } => None,
        }
    }

    fn install_cold(&mut self, key: &[u8], expect: &Bytes, ext: ExtentId, ver: u64) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        let ok = match v {
            CVal::Hot(b) => Bytes::ptr_eq(b, expect),
            CVal::Promoted { bytes, clean: None, ver: v, .. } => Bytes::ptr_eq(bytes, expect) && *v == ver,
            _ => false,
        };
        if ok {
            *v = CVal::Cold { ext, len: expect.len() as u32, ver, missed: AtomicBool::new(false) };
        }
        ok
    }

    fn drop_clean(&mut self, key: &[u8]) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        match *v {
            CVal::Promoted { ref bytes, clean: Some(ext), ver, .. } => {
                *v = CVal::Cold { ext, len: bytes.len() as u32, ver, missed: AtomicBool::new(false) };
                true
            }
            _ => false,
        }
    }

    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        match *v {
            CVal::Cold { ext: e, ver, .. } if e == ext => {
                if !keep_clean {
                    tier.release(ext);
                }
                *v = CVal::Promoted { bytes, clean: keep_clean.then_some(ext), at: now, ver };
                true
            }
            _ => false,
        }
    }

    fn version(&self, key: &[u8]) -> Option<u64> {
        match self.map.get(key)? {
            CVal::Hot(_) => None,
            CVal::Promoted { ver, .. } | CVal::Cold { ver, .. } => Some(*ver),
        }
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        let v = self.map.get(key)?;
        Some((matches!(v, CVal::Cold { .. }), v.extent().is_some()))
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.map);
        Footprint { len, capacity, slot_bytes, table_bytes, ..Footprint::default() }
    }
}
