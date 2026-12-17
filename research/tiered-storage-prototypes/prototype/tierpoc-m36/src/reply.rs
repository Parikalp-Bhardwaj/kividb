//! Output-buffer accounting. A reply holds `Bytes` handles that keep value
//! memory alive after the command has finished until the reply is written
//! to the socket.
//!
//! Two budgets:
//! - per client: every reply byte, charged when the reply is built;
//! - global (`ReplyBudget`, one per store): memory that is not a resident
//!   value. Two kinds of allocation are charged there:
//!   - bytes read from the tier. They are reserved on both budgets *before*
//!     the read. The global part is a `Charge` that follows the allocation:
//!     it is held by the command, handed to the I/O operation if the command
//!     stops waiting, and kept by the reply; it ends when the bytes are
//!     dropped or installed as a resident value.
//!   - retained values: a resident value that is overwritten, deleted or
//!     demoted while a reply still holds it (`ShardMap::retire`).
//!
//! Strict mode (`Config::max_memory`) makes the global budget one cap on
//! everything the store owns: resident values and key metadata count too,
//! so moving a value from resident to retained changes nothing, and writes
//! are admitted against the same limit (`ReplyBudget::admit`).
//!
//! A reservation that fails is `Error::ReplyLimit` before any read and
//! before any mutation, so INCR and APPEND either run once or not at all.
//! Their own replies are integers (0 bytes), so charging them cannot fail.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::{Bytes, Error};

/// One connection. Its budget plays the role of KiviDB's
/// `client-output-buffer-limit` for the bytes this prototype returns.
pub struct Client {
    limit: usize,
    used: AtomicUsize,
}

/// The store-wide cap on reply memory that is not a resident value.
pub struct ReplyBudget {
    limit: usize,
    used: AtomicUsize,
    max_seen: AtomicUsize,
    retained: AtomicUsize,
    strict: bool,
}

impl ReplyBudget {
    pub fn new(limit: usize) -> ReplyBudget {
        ReplyBudget {
            limit,
            used: AtomicUsize::new(0),
            max_seen: AtomicUsize::new(0),
            retained: AtomicUsize::new(0),
            strict: false,
        }
    }

    /// The strict-mode budget. `reserved` is charged for good: memory the
    /// tier may hold whatever the commands do (its I/O buffers).
    pub fn strict(limit: usize, reserved: usize) -> ReplyBudget {
        ReplyBudget {
            limit,
            used: AtomicUsize::new(reserved),
            max_seen: AtomicUsize::new(reserved),
            retained: AtomicUsize::new(0),
            strict: true,
        }
    }

    pub fn is_strict(&self) -> bool {
        self.strict
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Everything charged: tier-read charges and retained values.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// The highest total a successful reservation or admission left.
    /// Outside strict mode retained values are charged without a limit
    /// check, so `used` itself may exceed the limit.
    pub fn max_seen(&self) -> usize {
        self.max_seen.load(Ordering::Relaxed)
    }

    /// Bytes of overwritten values still held by replies.
    pub fn retained(&self) -> usize {
        self.retained.load(Ordering::Relaxed)
    }

    /// A retained value: the memory already exists, so this cannot fail.
    /// In strict mode it was already charged as resident.
    pub(crate) fn retain(&self, bytes: usize) {
        if !self.strict || cfg!(feature = "mut_strict_retain_counts_twice") {
            self.used.fetch_add(bytes, Ordering::Relaxed);
        }
        self.retained.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Strict mode: a write that adds `add` bytes and, under the same lock,
    /// frees `frees` bytes fits if the total after both is within the limit.
    /// Until the old value is freed `used` may be above it by `frees`.
    pub(crate) fn admit(&self, add: usize, frees: usize) -> Result<(), Error> {
        let limit = if cfg!(feature = "mut_admit_ignores_limit") { usize::MAX / 2 } else { self.limit + frees };
        let now = take(&self.used, limit, add).ok_or(Error::OutOfMemory)?;
        self.max_seen.fetch_max(now - frees, Ordering::Relaxed);
        Ok(())
    }

    /// Strict mode: memory the store no longer owns.
    pub(crate) fn free(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }

    pub(crate) fn release_retained(&self, bytes: usize) {
        if !cfg!(feature = "mut_reply_leak") {
            self.retained.fetch_sub(bytes, Ordering::Relaxed);
            self.used.fetch_sub(bytes, Ordering::Relaxed);
        }
    }
}

fn take(used: &AtomicUsize, limit: usize, n: usize) -> Option<usize> {
    let before = used.fetch_add(n, Ordering::Relaxed);
    if before + n > limit {
        used.fetch_sub(n, Ordering::Relaxed);
        return None;
    }
    Some(before + n)
}

/// Tier-read bytes charged on the global budget, released when dropped.
pub struct Charge {
    budget: Arc<ReplyBudget>,
    bytes: usize,
}

impl Charge {
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The bytes became a resident value. Strict mode keeps them charged as
    /// such; otherwise resident values are not on this budget.
    pub(crate) fn install(mut self) {
        if self.budget.strict && !cfg!(feature = "mut_strict_install_releases") {
            self.bytes = 0;
        }
    }

    /// Moves `n` bytes of this charge into a new one.
    pub(crate) fn split(&mut self, n: usize) -> Charge {
        assert!(n <= self.bytes);
        self.bytes -= n;
        Charge {
            budget: self.budget.clone(),
            bytes: n,
        }
    }

    pub(crate) fn absorb(&mut self, other: Charge) {
        debug_assert!(Arc::ptr_eq(&self.budget, &other.budget));
        let mut other = other;
        self.bytes += std::mem::take(&mut other.bytes);
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes > 0 && !cfg!(feature = "mut_reply_leak") {
            self.budget.used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

/// Bytes reserved on a client and on the global budget. The global part
/// may be split off and travel with the bytes read.
pub(crate) struct Reservation<'c> {
    client: &'c Client,
    bytes: usize,
    pub global: Charge,
}

impl Reservation<'_> {
    /// The client bytes, and the global charge as an owned value.
    fn into_parts(mut self) -> (usize, Charge) {
        let global = Charge {
            budget: self.global.budget.clone(),
            bytes: std::mem::take(&mut self.global.bytes),
        };
        (std::mem::take(&mut self.bytes), global)
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !cfg!(feature = "mut_reply_leak") {
            self.client.used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

impl Client {
    pub fn new(limit: usize) -> Client {
        Client {
            limit,
            used: AtomicUsize::new(0),
        }
    }

    /// Bytes currently held by this client's unwritten replies and
    /// reservations.
    pub fn reply_bytes(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    pub(crate) fn reserve(&self, global: &Arc<ReplyBudget>, bytes: usize) -> Result<Reservation<'_>, Error> {
        take(&self.used, self.limit, bytes).ok_or(Error::ReplyLimit)?;
        match take(&global.used, global.limit, bytes) {
            Some(now) => {
                global.max_seen.fetch_max(now, Ordering::Relaxed);
                Ok(Reservation {
                    client: self,
                    bytes,
                    global: Charge {
                        budget: global.clone(),
                        bytes,
                    },
                })
            }
            None => {
                self.used.fetch_sub(bytes, Ordering::Relaxed);
                Err(Error::ReplyLimit)
            }
        }
    }

    /// Charges the reply bytes not already covered by `held`. The reply
    /// then owns the client bytes and keeps the global charge.
    pub(crate) fn charge<'c>(&'c self, value: Value, held: Option<Reservation<'c>>) -> Result<Reply<'c>, Error> {
        let covered = held.as_ref().map_or(0, |r| r.bytes);
        let extra = value.bytes().saturating_sub(covered);
        if extra > 0 && take(&self.used, self.limit, extra).is_none() {
            return Err(Error::ReplyLimit);
        }
        let (covered, global) = match held {
            Some(r) => {
                let (b, g) = r.into_parts();
                (b, Some(g))
            }
            None => (0, None),
        };
        Ok(Reply {
            value,
            client: self,
            bytes: covered + extra,
            _global: global,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Nil,
    Ok,
    Int(i64),
    Bulk(Bytes),
    Multi(Vec<Option<Bytes>>),
}

impl Value {
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Value::Bulk(b) => b.len(),
            Value::Multi(v) => v.iter().flatten().map(|b| b.len()).sum(),
            _ => 0,
        }
    }
}

pub struct Reply<'c> {
    pub value: Value,
    client: &'c Client,
    bytes: usize,
    _global: Option<Charge>,
}

impl Reply<'_> {
    /// Simulates writing the reply to the socket; the charge ends here.
    pub fn write_to(self, out: &mut Vec<u8>) {
        match &self.value {
            Value::Bulk(b) => out.extend_from_slice(b),
            Value::Multi(v) => v.iter().flatten().for_each(|b| out.extend_from_slice(b)),
            _ => {}
        }
    }
}

impl Drop for Reply<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 && !cfg!(feature = "mut_reply_leak") {
            self.client.used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

impl std::fmt::Debug for Reply<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reply").field("value", &self.value).finish()
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("limit", &self.limit)
            .field("used", &self.reply_bytes())
            .finish()
    }
}
