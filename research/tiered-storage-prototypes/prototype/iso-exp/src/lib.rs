//! `tierpoc`: a small string store with KiviDB's concurrency shape, used to
//! test the tiered-storage design before touching KiviDB. Milestones 1–3 of
//! `MINIMAL-POC-DESIGN.md`: sharded map, residency pins, logical versions,
//! the `run_command` protocol with synchronous fetches, and a cold tier that
//! is either in memory or in segment files behind a bounded I/O pool.
//! See DESIGN-NOTES.md.

pub mod checker;
mod cold;
mod command;
mod demoter;
mod hash;
mod pin;
pub mod record;
mod reply;
mod shard;
mod stats;
pub mod sync;
pub mod tier;

#[cfg(not(loom))]
pub mod disk;
#[cfg(not(loom))]
pub mod file;
#[cfg(not(loom))]
pub mod io;
#[cfg(not(loom))]
pub mod plain;
#[cfg(not(loom))]
pub mod park;
#[cfg(not(loom))]
pub mod ablation;

use std::sync::atomic::AtomicU64;
use std::time::Duration;

pub use command::Cmd;
pub use demoter::Demote;
pub use hash::hash_key;
pub use reply::{Client, Reply, ReplyBudget, Value};
pub use shard::key_overhead;
pub use stats::StatsSnapshot;
pub use tier::TierStats;

use pin::PinTable;
use shard::{Shard, Val};
use stats::Stats;
use tier::{MemTier, Tier};

pub type Bytes = std::sync::Arc<[u8]>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// RAM only, no pins: the baseline for pricing the pin.
    RamNoPin,
    /// RAM only, pins and pre-check executed, demoter disabled.
    Ram,
    /// Values may be demoted to the tier.
    Tiered,
}

/// How commands meet cold values (ARCHITECTURE-COMPARISON-M3.5.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arch {
    /// Residency pins, a pre-check and unchanged handlers (milestones 1–3).
    A,
    /// Cold-aware handlers: one lookup, cold values captured under the
    /// shard lock with an extent ref, no pins.
    B,
    /// B, but an RMW that keeps finding new cold versions pins its key.
    C,
    /// A, B or C per command kind, from `Config::mixed`, on one store.
    Mixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinKind {
    /// Pins belong to the key (striped table). The design under test.
    Key,
    /// Pins belong to the entry seen by the pre-check. Known to be wrong
    /// (CONCURRENCY-COUNTEREXAMPLES.md section 2); kept for comparison.
    Entry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Promote {
    Never,
    Always,
    OnSecondMiss,
}

#[derive(Clone, Debug)]
pub enum TierKind {
    Mem,
    #[cfg(not(loom))]
    Disk(disk::DiskConfig),
}

#[derive(Clone, Debug)]
pub struct Config {
    pub arch: Arch,
    pub shards: usize,
    pub pin_stripes: usize,
    pub mode: Mode,
    pub pins: PinKind,
    pub promote: Promote,
    pub keep_clean_copy: bool,
    /// Demoter ticks during which a promoted value is not demoted again.
    pub promote_floor: u64,
    /// A: rounds before the pinned fallback. C: unpinned cold captures an
    /// RMW may make before it pins. B ignores it.
    pub max_rounds: u32,
    pub tier: TierKind,
    /// Store-wide cap on reply memory that is not a resident value: bytes
    /// read from the tier, plus overwritten values that replies still hold.
    pub reply_bytes_global: usize,
    /// How long one command may wait for tier reads in total, across all its
    /// keys, rounds and retries; bounds how long the fallback holds its pins.
    /// It bounds the client's wait, not the I/O: a read that outlives it
    /// keeps its buffer, permits and charge until the OS returns.
    pub read_timeout: Option<Duration>,
    /// `Arch::Mixed`: the protocol of GET, SET, DEL, INCR, APPEND, MGET and
    /// MSET, in that order (`Cmd::kind`).
    pub mixed: [Arch; 7],
    /// Strict mode: one cap on resident and retained values, tier-read
    /// results, the tier's I/O buffers and estimated key metadata. A write
    /// that would exceed it fails with `OutOfMemory` and changes nothing.
    /// Replaces `reply_bytes_global`. `None`: off.
    pub max_memory: Option<usize>,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            arch: Arch::A,
            shards: 64,
            pin_stripes: 4096,
            mode: Mode::Tiered,
            pins: PinKind::Key,
            promote: Promote::Never,
            keep_clean_copy: true,
            promote_floor: 0,
            max_rounds: 3,
            tier: TierKind::Mem,
            reply_bytes_global: 64 << 20,
            read_timeout: None,
            mixed: [Arch::C, Arch::A, Arch::C, Arch::A, Arch::C, Arch::A, Arch::C],
            max_memory: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// The record read back is not the one the locator named (I2).
    Corrupt,
    /// The client's unwritten replies would exceed its budget.
    ReplyLimit,
    /// A handler met a cold value it cannot read (I5). Never in a correct build.
    ColdInHandler,
    NotInteger,
    Overflow,
    Cancelled,
    /// The device reported an error (EIO or similar).
    Io,
    /// The tier has no space for the record (capacity bound or ENOSPC).
    DiskFull,
    /// The record cannot be stored in the tier (key, value or segment size).
    TooLarge,
    /// No I/O slot, buffer or byte budget free; nothing was done.
    Busy,
    /// The read did not complete within `read_timeout`.
    Timeout,
    /// Strict mode: the write would take memory past `max_memory`.
    OutOfMemory,
}

/// Value memory by owner. `resident` is summed from per-shard counters, so
/// the hot path never touches a shared counter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Memory {
    pub resident: u64,
    /// Overwritten, deleted or demoted values still held by a reply.
    pub retained: usize,
    pub retained_values: usize,
    /// Tier-read charges: reserved, in flight, completed or held by replies.
    pub tier_reads: usize,
    /// Strict mode: estimated key metadata, and the tier's I/O buffer bound.
    pub metadata: u64,
    pub io_reserved: usize,
    /// Everything above; in strict mode this is the budget's own counter.
    pub total: usize,
}

/// Where the store's bytes are, for the bench and for tests.
#[derive(Clone, Copy, Debug, Default)]
pub struct Residency {
    pub keys: u64,
    pub key_bytes: u64,
    pub hot_keys: u64,
    pub hot_value_bytes: u64,
    pub cold_keys: u64,
    pub cold_value_bytes: u64,
    pub clean_copies: u64,
    /// Hash-map slots (capacity, including empty ones and control bytes).
    pub map_bytes: u64,
}

pub struct Store {
    cfg: Config,
    shards: Box<[Shard]>,
    shard_shift: u32,
    pins: PinTable,
    tier: Box<dyn Tier>,
    replies: std::sync::Arc<ReplyBudget>,
    #[cfg(not(loom))]
    faults: Option<std::sync::Arc<file::FaultPlan>>,
    clock: AtomicU64,
    stats: Stats,
}

impl Store {
    pub fn new(cfg: Config) -> Store {
        Store::try_new(cfg).expect("cannot create the tier")
    }

    pub fn try_new(cfg: Config) -> std::io::Result<Store> {
        assert!(cfg.shards.is_power_of_two() && cfg.max_rounds >= 1);
        #[cfg(not(loom))]
        let mut faults = None;
        let tier: Box<dyn Tier> = match &cfg.tier {
            TierKind::Mem => Box::new(MemTier::default()),
            #[cfg(not(loom))]
            TierKind::Disk(d) => {
                let t = disk::DiskTier::new(d.clone())?;
                faults = t.fault_plan();
                Box::new(t)
            }
        };
        let replies = std::sync::Arc::new(match cfg.max_memory {
            Some(max) => ReplyBudget::strict(max, tier.memory_bound()),
            None => ReplyBudget::new(cfg.reply_bytes_global),
        });
        Ok(Store {
            shards: (0..cfg.shards).map(|_| Shard::new(replies.clone())).collect(),
            shard_shift: 64 - cfg.shards.trailing_zeros(),
            pins: PinTable::new(cfg.pin_stripes),
            tier,
            replies,
            #[cfg(not(loom))]
            faults,
            clock: AtomicU64::new(0),
            stats: Stats::default(),
            cfg,
        })
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    fn shard_of(&self, hash: u64) -> usize {
        if self.cfg.shards == 1 {
            0
        } else {
            (hash >> self.shard_shift) as usize
        }
    }

    pub fn shard_index(&self, key: &[u8]) -> usize {
        self.shard_of(hash_key(key))
    }

    pub fn get<'c>(&self, c: &'c Client, key: &[u8]) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::Get(key))
    }

    pub fn set<'c>(&self, c: &'c Client, key: &[u8], v: impl Into<Bytes>) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::Set(key, v.into()))
    }

    pub fn del<'c>(&self, c: &'c Client, key: &[u8]) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::Del(key))
    }

    pub fn incr<'c>(&self, c: &'c Client, key: &[u8], by: i64) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::Incr(key, by))
    }

    pub fn append<'c>(&self, c: &'c Client, key: &[u8], v: &[u8]) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::Append(key, v))
    }

    pub fn mget<'c>(&self, c: &'c Client, keys: &[&[u8]]) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::MGet(keys))
    }

    pub fn mset<'c>(&self, c: &'c Client, pairs: &[(&[u8], Bytes)]) -> Result<Reply<'c>, Error> {
        self.run(c, Cmd::MSet(pairs))
    }

    /// Advances the demoter's clock, used by the promotion floor.
    pub fn tick(&self) {
        self.clock.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    /// The key's logical value, read from RAM or the extent. Tests only.
    pub fn peek(&self, key: &[u8]) -> Option<Bytes> {
        let ext = {
            let g = self.shards[self.shard_index(key)].lock.read().unwrap();
            match &g.map.get(key)?.val {
                Val::Hot { bytes, .. } => return Some(bytes.clone()),
                Val::Cold { ext, .. } => {
                    self.tier.add_ref(*ext);
                    *ext
                }
            }
        };
        let v = self.tier.peek(ext);
        self.tier.release(ext);
        v
    }

    /// The key's logical version. Tests only.
    pub fn version(&self, key: &[u8]) -> Option<u64> {
        let g = self.shards[self.shard_index(key)].lock.read().unwrap();
        g.map.get(key).map(|e| e.ver)
    }

    pub fn is_cold(&self, key: &[u8]) -> bool {
        let g = self.shards[self.shard_index(key)].lock.read().unwrap();
        g.map.get(key).is_some_and(|e| e.is_cold())
    }

    /// (record writes, record reads) of the tier.
    pub fn io_counts(&self) -> (u64, u64) {
        let st = self.tier.stats();
        (st.writes, st.reads)
    }

    pub fn tier_stats(&self) -> TierStats {
        self.tier.stats()
    }

    /// The store-wide reply budget (bytes read from the tier, not yet written).
    pub fn reply_budget(&self) -> &ReplyBudget {
        &self.replies
    }

    /// Frees retained values that only the store still holds. Takes each
    /// shard's write lock; runs on its own when a reservation fails.
    pub fn reap_retained(&self) -> usize {
        self.shards.iter().map(|s| s.lock.write().unwrap().reap()).sum()
    }

    pub fn memory(&self) -> Memory {
        let mut m = Memory::default();
        for s in self.shards.iter() {
            let g = s.lock.read().unwrap();
            m.resident += g.resident;
            m.metadata += g.meta;
            m.retained_values += g.retained_values();
        }
        m.retained = self.replies.retained();
        let used = self.replies.used();
        if self.replies.is_strict() {
            m.io_reserved = self.tier.memory_bound();
            let owned = m.retained + (m.resident + m.metadata) as usize + m.io_reserved;
            m.tier_reads = used.saturating_sub(owned);
            m.total = used;
        } else {
            m.tier_reads = used.saturating_sub(m.retained);
            m.total = used + m.resident as usize;
        }
        m
    }

    /// Reserves reply bytes; a refusal first frees what retained values it can.
    pub(crate) fn reserve<'c>(&self, c: &'c Client, bytes: usize) -> Result<reply::Reservation<'c>, Error> {
        c.reserve(&self.replies, bytes).or_else(|e| {
            if self.replies.retained() > 0 && self.reap_retained() > 0 {
                c.reserve(&self.replies, bytes)
            } else {
                Err(e)
            }
        })
    }

    /// The disk tier's fault plan, to change faults while the store runs.
    #[cfg(not(loom))]
    pub fn faults(&self) -> Option<&file::FaultPlan> {
        self.faults.as_deref()
    }

    /// The same plan, to use after the store is gone.
    #[cfg(not(loom))]
    pub fn fault_plan(&self) -> Option<std::sync::Arc<file::FaultPlan>> {
        self.faults.clone()
    }

    /// Test helper: XOR byte `at` of the record a cold key points to.
    pub fn corrupt_record(&self, key: &[u8], at: usize, xor: u8) -> bool {
        let ext = match self.shards[self.shard_index(key)].lock.read().unwrap().map.get(key).map(|e| &e.val) {
            Some(Val::Cold { ext, .. }) => *ext,
            _ => return false,
        };
        self.tier.corrupt(ext, at, xor)
    }

    /// Waits until no tier operation is running (cancelled reads finish in
    /// the background). False on timeout.
    #[cfg(not(loom))]
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let end = std::time::Instant::now() + timeout;
        while self.tier.busy_ops() > 0 {
            if std::time::Instant::now() > end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }

    pub fn residency(&self) -> Residency {
        let mut r = Residency::default();
        let slot = std::mem::size_of::<(Box<[u8]>, shard::Entry)>() as u64 + 1;
        for s in self.shards.iter() {
            let g = s.lock.read().unwrap();
            r.map_bytes += g.map.capacity() as u64 * slot;
            for (k, e) in g.map.iter() {
                r.keys += 1;
                r.key_bytes += k.len() as u64;
                match &e.val {
                    Val::Hot { bytes, clean } => {
                        r.hot_keys += 1;
                        r.hot_value_bytes += bytes.len() as u64;
                        r.clean_copies += clean.is_some() as u64;
                    }
                    Val::Cold { len, .. } => {
                        r.cold_keys += 1;
                        r.cold_value_bytes += *len as u64;
                    }
                }
            }
        }
        r
    }

    /// At quiescence: no pins held, and every live extent has exactly the
    /// refs the index owns (one per `Cold` or clean copy naming it).
    pub fn leaks(&self) -> Vec<String> {
        let mut out = Vec::new();
        let pins = self.pins.total();
        if pins != 0 {
            out.push(format!("{pins} key pins held"));
        }
        let busy = self.tier.busy_ops();
        if busy != 0 {
            // Running operations hold extent refs of their own.
            out.push(format!("{busy} tier operations still running"));
            return out;
        }
        // A map, not a list: the isolation harness checks stores with millions of extents.
        let mut owned: std::collections::HashMap<tier::ExtentId, u32> = std::collections::HashMap::new();
        for s in self.shards.iter() {
            let g = s.lock.read().unwrap();
            for (k, e) in g.map.iter() {
                let n = e.entry_pins.load(sync::Ordering::Relaxed);
                if n != 0 {
                    out.push(format!("{n} entry pins on {:?}", String::from_utf8_lossy(k)));
                }
                if let Some(ext) = e.extent() {
                    *owned.entry(ext).or_insert(0) += 1;
                }
            }
        }
        let live = self.tier.live_refs();
        for &(ext, refs) in &live {
            let want = owned.get(&ext).copied().unwrap_or(0);
            if refs != want {
                out.push(format!("extent {ext} has {refs} refs, index owns {want}"));
            }
        }
        let live: std::collections::HashSet<tier::ExtentId> = live.iter().map(|&(x, _)| x).collect();
        for ext in owned.keys() {
            if !live.contains(ext) {
                out.push(format!("index names freed extent {ext}"));
            }
        }
        out
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    fn tiered(pin_stripes: usize) -> Store {
        Store::new(Config {
            pin_stripes,
            ..Config::default()
        })
    }

    #[test]
    fn pinned_key_is_not_demoted() {
        let s = tiered(4096);
        let c = Client::new(usize::MAX);
        s.set(&c, b"k", &b"v"[..]).unwrap();
        let h = hash_key(b"k");
        s.pins.pin(h);
        assert_eq!(s.demote(b"k"), Demote::Pinned);
        s.pins.unpin(h);
        assert_eq!(s.demote(b"k"), Demote::Done);
        assert!(s.leaks().is_empty(), "{:?}", s.leaks());
    }

    #[test]
    fn shared_stripe_only_delays_demotion() {
        let s = tiered(1);
        let c = Client::new(usize::MAX);
        s.set(&c, b"a", &b"1"[..]).unwrap();
        s.set(&c, b"b", &b"2"[..]).unwrap();
        s.pins.pin(hash_key(b"a"));
        assert_eq!(s.demote(b"b"), Demote::Pinned);
        s.pins.unpin(hash_key(b"a"));
        assert_eq!(s.demote(b"b"), Demote::Done);
        assert_eq!(s.get(&c, b"b").unwrap().value, Value::Bulk(b"2"[..].into()));
    }
}
