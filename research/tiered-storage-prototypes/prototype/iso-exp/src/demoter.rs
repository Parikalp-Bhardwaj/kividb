//! One demotion step per key: D1 snapshot under the read lock, D2 write the
//! extent with no lock held, D4 install under the write lock only if the
//! version is unchanged and no pin covers the key. A failed D2 (disk full,
//! I/O error, busy) leaves the value hot and untouched.

use crate::shard::Val;
use crate::stats::inc;
use crate::sync::Ordering;
use crate::{hash_key, Error, Mode, PinKind, Store};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Demote {
    Done,
    Disabled,
    NotHot,
    Floor,
    Pinned,
    Changed,
    Failed(Error),
}

impl Store {
    pub fn demote(&self, key: &[u8]) -> Demote {
        if self.cfg.mode != Mode::Tiered {
            return Demote::Disabled;
        }
        let hash = hash_key(key);
        let shard = &self.shards[self.shard_of(hash)];
        let now = self.clock.load(std::sync::atomic::Ordering::Relaxed);

        let (bytes, clean, ver) = {
            let g = shard.lock.read().unwrap();
            let Some(e) = g.map.get(key) else {
                return Demote::NotHot;
            };
            let Val::Hot { bytes, clean } = &e.val else {
                return Demote::NotHot;
            };
            if e.promoted_at.is_some_and(|t| t + self.cfg.promote_floor > now) {
                inc(&self.stats.demote_floor);
                return Demote::Floor;
            }
            (bytes.clone(), *clean, e.ver)
        };

        // A clean copy needs no write; otherwise the new extent's one ref
        // belongs to this function until D4 hands it to the index.
        let written = match clean {
            Some(_) => None,
            None => match self.tier.write(key, ver, &bytes) {
                Ok(ext) => Some(ext),
                Err(e) => {
                    inc(&self.stats.demote_failed);
                    return Demote::Failed(e);
                }
            },
        };
        // Our own copy would make D4 count the value as retained by a reader.
        let len = bytes.len() as u32;
        drop(bytes);

        let mut g = shard.lock.write().unwrap();
        let mut used = None;
        let mut gone = None;
        let outcome = match g.map.get_mut(key) {
            Some(e) if e.ver == ver && !e.is_cold() => {
                let pinned = match self.cfg.pins {
                    PinKind::Key => self.pins.is_pinned(hash),
                    PinKind::Entry => e.entry_pins.load(Ordering::Relaxed) > 0,
                };
                let Val::Hot { clean, .. } = e.val else { unreachable!() };
                if pinned && !cfg!(feature = "mut_demoter_ignores_pin") {
                    Demote::Pinned
                } else if let Some(ext) = clean.or(written) {
                    // Same version means same bytes, so the entry's current
                    // clean copy is as good as the extent written above.
                    gone = Some(std::mem::replace(&mut e.val, Val::Cold { ext, len }));
                    e.missed = crate::sync::AtomicBool::new(false);
                    e.promoted_at = None;
                    used = Some(ext);
                    Demote::Done
                } else {
                    Demote::Changed
                }
            }
            _ => Demote::Changed,
        };
        if let Some(Val::Hot { bytes, .. }) = gone {
            g.retire(bytes);
        }
        drop(g);
        if let Some(w) = written.filter(|w| used != Some(*w)) {
            self.tier.release(w);
        }
        match outcome {
            Demote::Done if written.is_none() => inc(&self.stats.demoted_clean),
            Demote::Done => inc(&self.stats.demoted),
            Demote::Pinned => inc(&self.stats.demote_pinned),
            _ => inc(&self.stats.demote_changed),
        }
        outcome
    }
}
