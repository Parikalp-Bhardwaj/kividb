//! Per-key residency pins as a striped counter table.
//!
//! A key's pin is the counter at `hash & mask`. Two keys that share a stripe
//! share a counter: a false positive only delays a demotion, never breaks
//! safety, and a false negative is impossible because one key always maps to
//! the same stripe. That is why the table stores no keys or full hashes.
//! Stripes are padded to 128 bytes (Apple M-series line size) so pins on
//! different stripes don't share a line.
//!
//! Ordering: Relaxed is enough. A command pins before its pre-check takes
//! the shard lock, and the demoter reads the pin under the same shard's write
//! lock, so the lock orders the two. A stale non-zero only skips a demotion.

use crate::sync::{AtomicU32, Ordering};

#[repr(align(128))]
struct Stripe(AtomicU32);

pub struct PinTable {
    stripes: Box<[Stripe]>,
    mask: u64,
}

impl PinTable {
    pub fn new(stripes: usize) -> PinTable {
        assert!(stripes.is_power_of_two());
        PinTable {
            stripes: (0..stripes).map(|_| Stripe(AtomicU32::new(0))).collect(),
            mask: stripes as u64 - 1,
        }
    }

    fn stripe(&self, hash: u64) -> &AtomicU32 {
        &self.stripes[(hash & self.mask) as usize].0
    }

    pub fn pin(&self, hash: u64) {
        self.stripe(hash).fetch_add(1, Ordering::Relaxed);
    }

    pub fn unpin(&self, hash: u64) {
        self.stripe(hash).fetch_sub(1, Ordering::Relaxed);
    }

    pub fn is_pinned(&self, hash: u64) -> bool {
        self.stripe(hash).load(Ordering::Relaxed) != 0
    }

    pub fn total(&self) -> u64 {
        self.stripes
            .iter()
            .map(|s| s.0.load(Ordering::Relaxed) as u64)
            .sum()
    }
}

/// Pins for every key of one command, dropped (unpinned) on every exit path.
/// Counters never block, so pin order cannot deadlock.
pub struct KeyPins<'a> {
    table: Option<&'a PinTable>,
    hashes: &'a [u64],
}

impl<'a> KeyPins<'a> {
    pub fn take(table: Option<&'a PinTable>, hashes: &'a [u64]) -> KeyPins<'a> {
        if let Some(t) = table {
            for &h in hashes {
                t.pin(h);
            }
        }
        KeyPins { table, hashes }
    }
}

impl Drop for KeyPins<'_> {
    fn drop(&mut self) {
        if let Some(t) = self.table {
            for &h in self.hashes {
                t.unpin(h);
            }
        }
    }
}
