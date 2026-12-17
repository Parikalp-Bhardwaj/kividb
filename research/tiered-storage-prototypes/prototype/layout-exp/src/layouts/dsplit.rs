//! D-split: the hot bytes and a box of tiering metadata side by side, as
//! `Option<Arc<[u8]>>` and `Option<Box<Side>>`. A hot GET reads only the
//! first, promoted values included; every key pays 8 more slot bytes.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::bmap::Side;
use super::{in_floor, map_footprint, Map};
use crate::{Bytes, Capture, Demote, ExtentId, Footprint, Found, Layout, Tier};

#[derive(Default)]
pub struct DVal {
    pub hot: Option<Bytes>,
    pub meta: Option<Box<Side>>,
}

#[derive(Default)]
pub struct DSplit {
    map: Map<DVal>,
    tiered: usize,
}

impl DSplit {
    fn drop_meta(&mut self, tier: &Tier, meta: Option<Box<Side>>) {
        if let Some(m) = meta {
            if let Some(ext) = m.ext {
                tier.release(ext);
            }
            self.tiered -= 1;
        }
    }
}

impl Layout for DSplit {
    const NAME: &'static str = "d-split";
    const EAGER_VERSION: bool = false;

    fn get(&self, tier: &Tier, key: &[u8]) -> Found {
        let Some(v) = self.map.get(key) else {
            return Found::Absent;
        };
        if let Some(b) = &v.hot {
            return Found::Hot(b.clone());
        }
        let m = v.meta.as_ref().expect("a cold value has metadata");
        let ext = m.ext.expect("a cold value has an extent");
        tier.add_ref(ext);
        m.missed.store(true, Relaxed);
        Found::Cold(Capture { ext, ver: m.ver, len: m.len })
    }

    fn set(&mut self, tier: &Tier, key: &[u8], bytes: Bytes, _: u64) {
        match self.map.get_mut(key) {
            Some(v) => {
                v.hot = Some(bytes);
                let meta = v.meta.take();
                self.drop_meta(tier, meta);
            }
            None => {
                self.map.insert(key.into(), DVal { hot: Some(bytes), meta: None });
            }
        }
    }

    fn del(&mut self, tier: &Tier, key: &[u8]) -> bool {
        match self.map.remove(key) {
            Some(v) => {
                self.drop_meta(tier, v.meta);
                true
            }
            None => false,
        }
    }

    fn demote_from(&self, key: &[u8], now: u32, floor: u32) -> Option<Demote> {
        let v = self.map.get(key)?;
        let bytes = v.hot.as_ref()?;
        Some(match &v.meta {
            None => Demote::Dirty { bytes: bytes.clone(), ver: None },
            Some(m) if in_floor(m.at, now, floor) => return None,
            Some(m) if m.ext.is_some() => Demote::Clean,
            Some(m) => Demote::Dirty { bytes: bytes.clone(), ver: Some(m.ver) },
        })
    }

    fn install_cold(&mut self, key: &[u8], expect: &Bytes, ext: ExtentId, ver: u64) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        if !v.hot.as_ref().is_some_and(|b| Bytes::ptr_eq(b, expect)) {
            return false;
        }
        match &mut v.meta {
            Some(m) if m.ext.is_some() || m.ver != ver => return false,
            Some(m) => {
                m.ext = Some(ext);
                m.at = 0;
            }
            None => {
                v.meta = Some(Box::new(Side { ext: Some(ext), len: expect.len() as u32, ver, ..Side::default() }));
                self.tiered += 1;
            }
        }
        v.hot = None;
        true
    }

    fn drop_clean(&mut self, key: &[u8]) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        match &mut v.meta {
            Some(m) if m.ext.is_some() && v.hot.is_some() => {
                m.at = 0;
                v.hot = None;
                true
            }
            _ => false,
        }
    }

    fn promote(&mut self, tier: &Tier, key: &[u8], ext: ExtentId, bytes: Bytes, keep_clean: bool, now: u32) -> bool {
        let Some(v) = self.map.get_mut(key) else {
            return false;
        };
        let Some(m) = v.meta.as_mut() else {
            return false;
        };
        if v.hot.is_some() || m.ext != Some(ext) {
            return false;
        }
        if !keep_clean {
            tier.release(ext);
            m.ext = None;
        }
        m.at = now;
        m.missed = AtomicBool::new(false);
        v.hot = Some(bytes);
        true
    }

    fn version(&self, key: &[u8]) -> Option<u64> {
        self.map.get(key)?.meta.as_ref().map(|m| m.ver)
    }

    fn state(&self, key: &[u8]) -> Option<(bool, bool)> {
        let v = self.map.get(key)?;
        Some((v.hot.is_none(), v.meta.as_ref().is_some_and(|m| m.ext.is_some())))
    }

    fn footprint(&self) -> Footprint {
        let (len, capacity, slot_bytes, table_bytes) = map_footprint(&self.map);
        Footprint {
            len,
            capacity,
            slot_bytes,
            side_len: self.tiered,
            side_capacity: self.tiered,
            side_slot_bytes: std::mem::size_of::<Side>(),
            table_bytes,
            side_bytes: self.tiered * std::mem::size_of::<Side>(),
        }
    }
}
