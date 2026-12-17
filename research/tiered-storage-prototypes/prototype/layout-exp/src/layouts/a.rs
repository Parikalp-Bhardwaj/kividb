//! A: today's prototype entry, field for field (tierpoc-m35 `shard::Entry`).
//! One large entry for hot and cold keys, version stored eagerly.
//! `id` and `entry_pins` serve only the deliberately wrong entry-pin
//! variant; they are kept here so A is exactly what the ablation priced.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};

use super::{in_floor, map_footprint, Map};
use crate::{Bytes, Capture, Demote, ExtentId, Footprint, Found, Layout, Tier};

pub enum Val {
    Hot { bytes: Bytes, clean: Option<ExtentId> },
    Cold { ext: ExtentId, len: u32 },
}

impl Val {
    pub fn extent(&self) -> Option<ExtentId> {
        match *self {
            Val::Hot { clean, .. } => clean,
            Val::Cold { ext, .. } => Some(ext),
        }
    }

    pub fn get(&self, tier: &Tier, ver: u64, missed: &AtomicBool) -> Found {
        match self {
            Val::Hot { bytes, .. } => Found::Hot(bytes.clone()),
            &Val::Cold { ext, len } => {
                tier.add_ref(ext);
                missed.store(true, Relaxed);
                Found::Cold(Capture { ext, ver, len })
            }
        }
    }

    pub fn demote_from(&self, ver: u64, promoted: bool) -> Option<Demote> {
        match self {
            Val::Cold { .. } => None,
            _ if promoted => None,
            Val::Hot { clean: Some(_), .. } => Some(Demote::Clean),
            Val::Hot { bytes, clean: None } => Some(Demote::Dirty { bytes: bytes.clone(), ver: Some(ver) }),
        }
    }

    /// Eager layouts check the version, as tierpoc's demoter does.
    pub fn install(&mut self, cur: u64, ext: ExtentId, ver: u64) -> bool {
        match self {
            Val::Hot { bytes, clean: None } if cur == ver => {
                *self = Val::Cold { ext, len: bytes.len() as u32 };
                true
            }
            _ => false,
        }
    }

    pub fn drop_clean(&mut self) -> bool {
        match self {
            &mut Val::Hot { ref bytes, clean: Some(ext) } => {
                *self = Val::Cold { ext, len: bytes.len() as u32 };
                true
            }
            _ => false,
        }
    }

    pub fn promote(&mut self, tier: &Tier, ext: ExtentId, bytes: Bytes, keep_clean: bool) -> bool {
        match *self {
            Val::Cold { ext: e, .. } if e == ext => {
                if !keep_clean {
                    tier.release(ext);
                }
                *self = Val::Hot { bytes, clean: keep_clean.then_some(ext) };
                true
            }
            _ => false,
        }
    }

    pub fn state(&self) -> (bool, bool) {
        (matches!(self, Val::Cold { .. }), self.extent().is_some())
    }
}

pub struct Entry {
    pub val: Val,
    pub ver: u64,
    pub id: u64,
    pub entry_pins: AtomicU32,
    pub missed: AtomicBool,
    pub promoted_at: Option<u64>,
}

#[derive(Default)]
pub struct A {
    map: Map<Entry>,
}

impl Layout for A {
    const NAME: &'static str = "a";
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
                if e.entry_pins.load(Relaxed) > 0 {
                    e.id = ver;
                    e.entry_pins = AtomicU32::new(0);
                }
                e.ver = ver;
                e.missed = AtomicBool::new(false);
                e.promoted_at = None;
                e.val = val;
            }
            None => {
                let e = Entry {
                    val,
                    ver,
                    id: ver,
                    entry_pins: AtomicU32::new(0),
                    missed: AtomicBool::new(false),
                    promoted_at: None,
                };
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
        let promoted = e.promoted_at.is_some_and(|t| in_floor(t as u32, now, floor));
        e.val.demote_from(e.ver, promoted)
    }

    fn install_cold(&mut self, key: &[u8], _: &Bytes, ext: ExtentId, ver: u64) -> bool {
        let Some(e) = self.map.get_mut(key) else {
            return false;
        };
        let done = e.val.install(e.ver, ext, ver);
        if done {
            e.promoted_at = None;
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
            e.promoted_at = None;
        }
        done
    }

    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        let Some(e) = self.map.get_mut(key) else {
            return false;
        };
        let done = e.val.promote(tier, ext, bytes, keep_clean);
        if done {
            e.promoted_at = Some(now as u64);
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
