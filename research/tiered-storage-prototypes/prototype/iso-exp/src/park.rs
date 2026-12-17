//! Parked GETs: a command worker that meets a cold value starts the read and
//! moves on; the I/O thread's `on_done` tells the worker to resume it.
//!
//! Same ownership as `cold_get` (architecture B): the capture takes an extent
//! ref under the shard lock, the reply bytes are reserved before the read,
//! and the read operation holds its own ref, buffer and permits until it
//! completes. Cancelling a parked read hands the reply charge to the
//! operation, which frees it with the result; nothing waits for the device.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::io::{OnDone, Pending};
use crate::reply::{Charge, Client, Reply, Reservation, Value};
use crate::shard::Val;
use crate::stats::inc;
use crate::tier::{ExtentId, Wait};
use crate::{hash_key, Bytes, Error, Store};

pub enum Lookup<'s> {
    Value(Option<Bytes>),
    Cold(Captured<'s>),
}

/// A cold value seen under the shard lock: its version and an extent ref.
/// The ref is released when this is dropped.
pub struct Captured<'s> {
    store: &'s Store,
    ext: ExtentId,
    ver: u64,
    len: u32,
}

impl Captured<'_> {
    /// Identifies the immutable record: equal pairs name the same bytes
    /// while either capture is alive.
    pub fn record(&self) -> (ExtentId, u64) {
        (self.ext, self.ver)
    }

    pub fn len(&self) -> usize {
        self.len as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for Captured<'_> {
    fn drop(&mut self) {
        self.store.tier.release(self.ext);
    }
}

/// A started read. Dropping it without `resume` or `cancel` also abandons
/// the result safely, but leaves the charge with the command until then.
pub struct Parked<'s, 'c> {
    cap: Captured<'s>,
    client: &'c Client,
    held: Reservation<'c>,
    charge: Option<Charge>,
    pending: Pending,
}

/// A command waiting for bytes another command reads. Its capture keeps
/// the record's extent alive, so the pair it was matched on stays unique.
pub struct Joined<'s, 'c> {
    _cap: Captured<'s>,
    client: &'c Client,
    held: Reservation<'c>,
}

impl<'c> Joined<'_, 'c> {
    /// `bytes` must come from a read of the same `(extent, version)`.
    pub fn resume(self, bytes: Bytes) -> Result<Reply<'c>, Error> {
        self.client.charge(Value::Bulk(bytes), Some(self.held))
    }
}

/// Bounds parked commands store-wide; a full queue is `Busy`.
pub struct ParkLimit {
    max: usize,
    now: AtomicUsize,
    peak: AtomicUsize,
    refused: AtomicUsize,
}

impl ParkLimit {
    pub fn new(max: usize) -> ParkLimit {
        ParkLimit {
            max,
            now: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            refused: AtomicUsize::new(0),
        }
    }

    pub fn try_take(&self) -> bool {
        let before = self.now.fetch_add(1, Ordering::Relaxed);
        if before >= self.max {
            self.now.fetch_sub(1, Ordering::Relaxed);
            self.refused.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.peak.fetch_max(before + 1, Ordering::Relaxed);
        true
    }

    pub fn put(&self) {
        self.now.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn now(&self) -> usize {
        self.now.load(Ordering::Relaxed)
    }

    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    pub fn refused(&self) -> usize {
        self.refused.load(Ordering::Relaxed)
    }

    pub fn reset_peak(&self) {
        self.peak.store(self.now(), Ordering::Relaxed);
    }
}

impl Store {
    /// One lookup under the shard read lock; GET linearizes here.
    pub fn lookup(&self, key: &[u8]) -> Lookup<'_> {
        let g = self.shards[self.shard_of(hash_key(key))].lock.read().unwrap();
        match g.map.get(key) {
            None => Lookup::Value(None),
            Some(e) => match e.val {
                Val::Hot { ref bytes, .. } => Lookup::Value(Some(bytes.clone())),
                Val::Cold { ext, len } => {
                    inc(&self.stats.precheck_cold);
                    // Safe while the index's own ref is held, i.e. under the lock.
                    self.tier.add_ref(ext);
                    Lookup::Cold(Captured {
                        store: self,
                        ext,
                        ver: e.ver,
                        len,
                    })
                }
            },
        }
    }

    /// Reserves the reply bytes and starts the read; never blocks on I/O.
    /// `Busy` or `ReplyLimit` leave nothing reserved and nothing running.
    pub fn park<'s, 'c>(&'s self, c: &'c Client, key: &[u8], cap: Captured<'s>, on_done: OnDone) -> Result<Parked<'s, 'c>, Error> {
        let mut held = self.reserve(c, cap.len()).inspect_err(|_| inc(&self.stats.reply_limited))?;
        let charge = Some(held.global.split(cap.len()));
        inc(&self.stats.fetches);
        let pending = self.tier.start_read(cap.ext, key, cap.ver, on_done).inspect_err(|e| self.count_error(*e))?;
        Ok(Parked {
            cap,
            client: c,
            held,
            charge,
            pending,
        })
    }

    /// Waits on another command's read of the same record (`Captured::record`)
    /// instead of starting one. Reserves its own reply bytes, so shared bytes
    /// are charged once per waiter: an overcount, never an undercount.
    pub fn join<'s, 'c>(&'s self, c: &'c Client, cap: Captured<'s>) -> Result<Joined<'s, 'c>, Error> {
        let held = self.reserve(c, cap.len()).inspect_err(|_| inc(&self.stats.reply_limited))?;
        Ok(Joined { _cap: cap, client: c, held })
    }

    /// Reply for a value found resident, as `cold_get` builds it.
    pub fn reply_hot<'c>(&self, c: &'c Client, v: Option<Bytes>) -> Result<Reply<'c>, Error> {
        c.charge(v.map_or(Value::Nil, Value::Bulk), None)
    }
}

impl<'c> Parked<'_, 'c> {
    pub fn is_ready(&self) -> bool {
        self.pending.is_ready()
    }

    pub fn record(&self) -> (ExtentId, u64) {
        self.cap.record()
    }

    /// Takes the result; blocks only if called before `on_done` ran.
    pub fn resume(mut self) -> Result<Reply<'c>, Error> {
        let res = self.pending.wait_charged(Wait::default(), &mut self.charge);
        let bytes = res.inspect_err(|e| self.cap.store.count_error(*e))?;
        if let Some(ch) = self.charge.take() {
            self.held.global.absorb(ch);
        }
        let reply = self.client.charge(Value::Bulk(bytes), Some(self.held));
        drop(self.cap);
        reply
    }

    /// Gives up on the result. The operation keeps running and frees the
    /// result and its charge when it completes.
    pub fn cancel(mut self) {
        inc(&self.cap.store.stats.cancelled);
        let stop = AtomicBool::new(true);
        let wait = Wait {
            cancel: Some(&stop),
            deadline: None,
        };
        // A result already published is taken and dropped with its charge here.
        let _ = self.pending.wait_charged(wait, &mut self.charge);
    }
}
