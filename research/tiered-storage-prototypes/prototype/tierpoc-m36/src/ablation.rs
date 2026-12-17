//! Benchmark-only ablation ladder (HOT-PATH-OVERHEAD-ANALYSIS.md).
//!
//! `Ladder<E, F>` is `PlainStore` plus the hot-path mechanisms named by the
//! bits of `F`. `F` is a const generic, so every configuration is its own
//! monomorphized code: a disabled mechanism is not compiled in at all, and
//! an enabled one feeds its result to `black_box` so it cannot be dropped.
//! `E` is the map's value type, `Bytes` or the real `shard::Entry`.
//!
//! Held constant everywhere: 64 shards, `std::sync::RwLock`, `hash_key`,
//! `Box<[u8]>` keys, `Arc<[u8]>` values, the system allocator, and one
//! dynamic call per operation (`Target`). Mechanisms follow what `Store`
//! (architecture A) does: a blind SET skips the pre-check, so the extra lock
//! and duplicate lookup apply to GET only.

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::RwLock;

use crate::hash::FxBuild;
use crate::pin::{KeyPins, PinTable};
use crate::plain::PlainStore;
use crate::reply::{Client, Value};
use crate::shard::{Entry, Val};
use crate::{hash_key, Bytes, Error, Store};

pub const EXTRA_HASH: u32 = 1 << 0;
pub const TEMP_ALLOC: u32 = 1 << 1;
pub const EXTRA_LOCK: u32 = 1 << 2;
pub const DUP_LOOKUP: u32 = 1 << 3;
pub const PIN: u32 = 1 << 4;
pub const BIG_ENTRY: u32 = 1 << 5;
pub const VERSION: u32 = 1 << 6;
pub const CLEAN_COPY: u32 = 1 << 7;
pub const REPLY_ACCT: u32 = 1 << 8;
pub const GLOBAL_ACCT: u32 = 1 << 9;
pub const PROMO_META: u32 = 1 << 10;
pub const WRAPPER: u32 = 1 << 11;
pub const CALLS: u32 = 1 << 12;
pub const DISPATCH: u32 = 1 << 13;

/// Ladder order: each rung adds the next one.
pub const MECHANISMS: [(&str, u32); 14] = [
    ("extra_hash", EXTRA_HASH),
    ("temp_alloc", TEMP_ALLOC),
    ("extra_lock", EXTRA_LOCK),
    ("dup_lookup", DUP_LOOKUP),
    ("pin", PIN),
    ("big_entry", BIG_ENTRY),
    ("version", VERSION),
    ("clean_copy", CLEAN_COPY),
    ("reply_acct", REPLY_ACCT),
    ("global_acct", GLOBAL_ACCT),
    ("promo_meta", PROMO_META),
    ("wrapper", WRAPPER),
    ("calls", CALLS),
    ("dispatch", DISPATCH),
];

/// The mechanisms `Store` with `Arch::A` runs on a hot GET or SET.
pub const MODEL_A: u32 = EXTRA_LOCK | DUP_LOOKUP | PIN | BIG_ENTRY | VERSION | CLEAN_COPY | REPLY_ACCT | PROMO_META | WRAPPER;
/// The mechanisms `Store` with `Arch::B` runs on a hot GET or SET.
pub const MODEL_B: u32 = BIG_ENTRY | VERSION | CLEAN_COPY | REPLY_ACCT | PROMO_META;

const fn rung(n: usize) -> u32 {
    let mut f = 0;
    let mut i = 0;
    while i < n {
        f |= MECHANISMS[i].1;
        i += 1;
    }
    f
}

/// Version and clean-copy metadata live in the big entry, so isolating
/// them brings it along.
const fn only(bit: u32) -> u32 {
    if bit & (VERSION | CLEAN_COPY | PROMO_META) != 0 {
        bit | BIG_ENTRY
    } else {
        bit
    }
}

pub fn flag_names(f: u32) -> String {
    let names: Vec<&str> = MECHANISMS.iter().filter(|m| f & m.1 != 0).map(|m| m.0).collect();
    if names.is_empty() {
        "none".into()
    } else {
        names.join("+")
    }
}

/// What the bench drives. One virtual call per operation for every target.
pub trait Target: Send + Sync {
    fn get(&self, c: &Client, key: &[u8]);
    fn set(&self, c: &Client, key: &[u8], v: &[u8]);
}

impl Target for PlainStore {
    fn get(&self, _: &Client, key: &[u8]) {
        black_box(PlainStore::get(self, key));
    }
    fn set(&self, _: &Client, key: &[u8], v: &[u8]) {
        black_box(PlainStore::set(self, key, v));
    }
}

impl Target for Store {
    fn get(&self, c: &Client, key: &[u8]) {
        black_box(Store::get(self, c, key).unwrap());
    }
    fn set(&self, c: &Client, key: &[u8], v: &[u8]) {
        black_box(Store::set(self, c, key, v).unwrap());
    }
}

/// `PlainStore` with owned values: GET copies the value into a reusable
/// per-thread reply buffer under the read lock, as KiviDB's `resp_bulk`
/// does, instead of cloning an `Arc`. Prices the refcounted value handle.
pub struct PlainCopy {
    shards: Box<[RwLock<HashMap<Box<[u8]>, Box<[u8]>, FxBuild>>]>,
    shift: u32,
}

thread_local! {
    static REPLY_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl PlainCopy {
    pub fn new(shards: usize) -> PlainCopy {
        PlainCopy {
            shards: (0..shards).map(|_| RwLock::new(HashMap::default())).collect(),
            shift: 64 - shards.trailing_zeros(),
        }
    }

    fn shard(&self, key: &[u8]) -> usize {
        (hash_key(key) >> self.shift) as usize
    }
}

impl Target for PlainCopy {
    fn get(&self, _: &Client, key: &[u8]) {
        REPLY_BUF.with(|b| {
            let mut out = b.borrow_mut();
            out.clear();
            if let Some(v) = self.shards[self.shard(key)].read().unwrap().get(key) {
                out.extend_from_slice(v);
            }
            black_box(&*out);
        });
    }

    fn set(&self, _: &Client, key: &[u8], v: &[u8]) {
        let v: Box<[u8]> = v.into();
        let mut g = self.shards[self.shard(key)].write().unwrap();
        match g.get_mut(key) {
            Some(old) => *old = v,
            None => {
                g.insert(key.into(), v);
            }
        }
        black_box(Value::Ok);
    }
}

/// `PlainStore` plus exactly the stores' reply accounting: `Client::charge`
/// on every reply, and its release when the reply drops.
pub struct PlainAcct(PlainStore);

impl Target for PlainAcct {
    fn get(&self, c: &Client, key: &[u8]) {
        black_box(c.charge(PlainStore::get(&self.0, key), None).unwrap());
    }
    fn set(&self, c: &Client, key: &[u8], v: &[u8]) {
        black_box(c.charge(PlainStore::set(&self.0, key, v), None).unwrap());
    }
}

/// `PlainStore` whose map values are the stores' own `shard::Entry`, so the
/// map slot is the same size, and nothing else: GET checks the tag and
/// clones, SET replaces the value in place.
pub struct PlainEntry {
    shards: Box<[RwLock<HashMap<Box<[u8]>, Entry, FxBuild>>]>,
    shift: u32,
}

impl PlainEntry {
    pub fn new(shards: usize) -> PlainEntry {
        PlainEntry {
            shards: (0..shards).map(|_| RwLock::new(HashMap::default())).collect(),
            shift: 64 - shards.trailing_zeros(),
        }
    }

    fn shard(&self, key: &[u8]) -> usize {
        (hash_key(key) >> self.shift) as usize
    }
}

impl Target for PlainEntry {
    fn get(&self, _: &Client, key: &[u8]) {
        let v = match self.shards[self.shard(key)].read().unwrap().get(key) {
            Some(e) => Value::Bulk(e.bytes().clone()),
            None => Value::Nil,
        };
        black_box(v);
    }

    fn set(&self, _: &Client, key: &[u8], v: &[u8]) {
        let v: Bytes = v.into();
        let mut g = self.shards[self.shard(key)].write().unwrap();
        match g.get_mut(key) {
            Some(e) => e.val = Val::Hot { bytes: v, clean: None },
            None => {
                g.insert(key.into(), Entry::new(Val::Hot { bytes: v, clean: None }, 0, 0));
            }
        }
        black_box(Value::Ok);
    }
}

pub trait Repr: Send + Sync + 'static {
    const BIG: bool;
    fn new(v: Bytes, ver: u64) -> Self;
    fn bytes(&self) -> &Bytes;
    fn is_hot(&self) -> bool;
    /// Overwrites the value; returns the old length.
    fn replace<const F: u32>(&mut self, v: Bytes, ver: u64) -> usize;
}

impl Repr for Bytes {
    const BIG: bool = false;
    fn new(v: Bytes, _: u64) -> Self {
        v
    }
    fn bytes(&self) -> &Bytes {
        self
    }
    fn is_hot(&self) -> bool {
        true
    }
    fn replace<const F: u32>(&mut self, v: Bytes, _: u64) -> usize {
        std::mem::replace(self, v).len()
    }
}

impl Repr for Entry {
    const BIG: bool = true;
    fn new(v: Bytes, ver: u64) -> Self {
        Entry::new(Val::Hot { bytes: v, clean: None }, ver, ver)
    }
    fn bytes(&self) -> &Bytes {
        match &self.val {
            Val::Hot { bytes, .. } => bytes,
            Val::Cold { .. } => unreachable!("nothing is cold in the ladder"),
        }
    }
    fn is_hot(&self) -> bool {
        !self.is_cold()
    }
    fn replace<const F: u32>(&mut self, v: Bytes, ver: u64) -> usize {
        if F & CLEAN_COPY != 0 {
            if let Some(ext) = self.extent() {
                black_box(ext);
            }
        }
        if F & VERSION != 0 {
            self.ver = ver;
        }
        let old = std::mem::replace(&mut self.val, Val::Hot { bytes: v, clean: None });
        if F & PROMO_META != 0 {
            if self.entry_pins.load(Relaxed) > 0 {
                self.id = ver;
            }
            self.missed = crate::sync::AtomicBool::new(false);
            self.promoted_at = None;
        }
        match old {
            Val::Hot { bytes, .. } => bytes.len(),
            Val::Cold { len, .. } => len as usize,
        }
    }
}

struct LShard<E> {
    map: HashMap<Box<[u8]>, E, FxBuild>,
    next: u64,
}

#[repr(align(128))]
struct Padded(AtomicUsize);

pub struct Ladder<E, const F: u32> {
    shards: Box<[RwLock<LShard<E>>]>,
    shift: u32,
    pins: PinTable,
    used: Padded,
    max_rounds: u32,
    arch: u8,
    max_memory: Option<usize>,
    nshards: usize,
}

enum LCmd<'a> {
    Get(&'a [u8]),
    Set(&'a [u8], Bytes),
}

enum LOut {
    Done,
    Retry,
}

impl<E: Repr, const F: u32> Ladder<E, F> {
    pub fn new(shards: usize) -> Self {
        assert_eq!(E::BIG, F & BIG_ENTRY != 0, "entry type does not match the flags");
        Ladder {
            shards: (0..shards)
                .map(|_| {
                    RwLock::new(LShard {
                        map: HashMap::default(),
                        next: 0,
                    })
                })
                .collect(),
            shift: 64 - shards.trailing_zeros(),
            pins: PinTable::new(4096),
            used: Padded(AtomicUsize::new(0)),
            max_rounds: black_box(3),
            arch: black_box(1),
            max_memory: black_box(None),
            nshards: black_box(shards),
        }
    }

    /// One command (one round, with `wrapper`). `calls` puts it behind a
    /// call the compiler may not inline, as the stores' `run_once` is.
    fn step(&self, c: &Client, cmd: LCmd) -> Result<LOut, Error> {
        if F & CALLS != 0 {
            self.step_call(c, cmd)
        } else {
            self.step_inline(c, cmd)
        }
    }

    #[inline(never)]
    fn step_call(&self, c: &Client, cmd: LCmd) -> Result<LOut, Error> {
        self.step_inline(c, cmd)
    }

    /// `dispatch`: the stores' prelude before the lookup, a command value
    /// matched after loads of `arch` and `max_memory`, and `shard_of`'s
    /// one-shard check.
    #[inline(always)]
    fn step_inline(&self, c: &Client, cmd: LCmd) -> Result<LOut, Error> {
        if F & DISPATCH != 0 && (self.arch == 3 || self.max_memory.is_some() || self.nshards == 1) {
            return Err(Error::Busy);
        }
        match cmd {
            LCmd::Get(k) => self.get_inner(c, k),
            LCmd::Set(k, v) => self.set_inner(c, k, v),
        }
    }

    fn locate(&self, key: &[u8]) -> (u64, usize) {
        let hash = hash_key(key);
        if F & EXTRA_HASH != 0 {
            black_box(hash_key(black_box(key)));
        }
        (hash, (hash >> self.shift) as usize)
    }

    fn get_inner(&self, c: &Client, key: &[u8]) -> Result<LOut, Error> {
        let (hash, shard) = self.locate(key);
        let _bufs = (F & TEMP_ALLOC != 0).then(|| black_box((vec![hash], vec![shard])));
        let hashes = [hash];
        let _pin = (F & PIN != 0).then(|| KeyPins::take(Some(&self.pins), &hashes));
        let s = &self.shards[shard];
        if F & EXTRA_LOCK != 0 {
            let g = s.read().unwrap();
            if F & DUP_LOOKUP != 0 {
                black_box(g.map.get(key).map(|e| e.is_hot()));
            }
        }
        let g = s.read().unwrap();
        if F & DUP_LOOKUP != 0 && F & EXTRA_LOCK == 0 {
            black_box(g.map.get(key).map(|e| e.is_hot()));
        }
        let v = match g.map.get(key) {
            None => Value::Nil,
            Some(e) if !e.is_hot() => return Ok(LOut::Retry),
            Some(e) => Value::Bulk(e.bytes().clone()),
        };
        drop(g);
        drop(_pin);
        let len = if let Value::Bulk(b) = &v { b.len() } else { 0 };
        if F & GLOBAL_ACCT != 0 {
            self.used.0.fetch_add(len, Relaxed);
        }
        if F & REPLY_ACCT != 0 {
            black_box(c.charge(v, None)?);
        } else {
            black_box(v);
        }
        if F & GLOBAL_ACCT != 0 {
            self.used.0.fetch_sub(len, Relaxed);
        }
        Ok(LOut::Done)
    }

    fn set_inner(&self, c: &Client, key: &[u8], v: Bytes) -> Result<LOut, Error> {
        let (hash, shard) = self.locate(key);
        let _bufs = (F & TEMP_ALLOC != 0).then(|| black_box((vec![hash], vec![shard])));
        let hashes = [hash];
        let _pin = (F & PIN != 0).then(|| KeyPins::take(Some(&self.pins), &hashes));
        let new_len = v.len();
        let mut g = self.shards[shard].write().unwrap();
        let ver = if F & VERSION != 0 {
            g.next += 1;
            g.next
        } else {
            0
        };
        let old_len = match g.map.get_mut(key) {
            Some(e) => e.replace::<F>(v, ver),
            None => {
                g.map.insert(key.into(), E::new(v, ver));
                0
            }
        };
        if F & GLOBAL_ACCT != 0 {
            self.used.0.fetch_add(new_len, Relaxed);
            self.used.0.fetch_sub(old_len, Relaxed);
        }
        drop(g);
        drop(_pin);
        if F & REPLY_ACCT != 0 {
            black_box(c.charge(Value::Ok, None)?);
        } else {
            black_box(Value::Ok);
        }
        Ok(LOut::Done)
    }

    /// The shape of `run_cancellable` with nothing cold: a command value,
    /// bounded rounds, an empty cold list, a two-way outcome, and `Result`
    /// plumbing around the handler.
    fn run(&self, c: &Client, cmd: LCmd) -> Result<(), Error> {
        for round in 1..=self.max_rounds {
            if round > 1 {
                black_box(round);
            }
            let cold: Vec<u64> = Vec::new();
            if cold.is_empty() {
                let out = match cmd {
                    LCmd::Get(k) => self.step(c, LCmd::Get(k)),
                    LCmd::Set(k, ref v) => self.step(c, LCmd::Set(k, v.clone())),
                };
                match out? {
                    LOut::Done => return Ok(()),
                    LOut::Retry => continue,
                }
            }
        }
        Err(Error::Busy)
    }
}

impl<E: Repr, const F: u32> Target for Ladder<E, F> {
    fn get(&self, c: &Client, key: &[u8]) {
        if F & WRAPPER != 0 {
            self.run(c, LCmd::Get(key)).unwrap();
        } else {
            self.step(c, LCmd::Get(key)).unwrap();
        }
    }

    fn set(&self, c: &Client, key: &[u8], v: &[u8]) {
        let v: Bytes = v.into();
        if F & WRAPPER != 0 {
            self.run(c, LCmd::Set(key, v)).unwrap();
        } else {
            self.step(c, LCmd::Set(key, v)).unwrap();
        }
    }
}

/// Every configuration the bench knows, by name.
pub fn names() -> Vec<String> {
    let mut v = vec!["plain-copy".to_string(), "plainstore".into(), "plainstore-acct".into(), "plainstore-entry".into()];
    v.extend((0..=MECHANISMS.len()).map(|n| format!("ladder:{n}")));
    v.extend(MECHANISMS.iter().map(|m| format!("only:{}", m.0)));
    v.extend(["model-a", "model-b", "store-a", "store-b", "store-c", "store-off"].map(String::from));
    v
}

/// The flags of a ladder or model configuration, for the report.
pub fn flags_of(name: &str) -> Option<u32> {
    if let Some(n) = name.strip_prefix("ladder:") {
        return n.parse().ok().filter(|n| *n <= MECHANISMS.len()).map(rung);
    }
    if let Some(m) = name.strip_prefix("only:") {
        return MECHANISMS.iter().find(|x| x.0 == m).map(|x| only(x.1));
    }
    match name {
        "model-a" => Some(MODEL_A),
        "model-b" => Some(MODEL_B),
        "plainstore" | "plain-copy" => Some(0),
        "plainstore-acct" => Some(REPLY_ACCT),
        "plainstore-entry" => Some(BIG_ENTRY),
        _ => None,
    }
}

macro_rules! ladder {
    ($f:expr, $shards:expr) => {{
        const F: u32 = $f;
        if F & BIG_ENTRY != 0 {
            Box::new(Ladder::<Entry, { F | BIG_ENTRY }>::new($shards)) as Box<dyn Target>
        } else {
            Box::new(Ladder::<Bytes, { F & !BIG_ENTRY }>::new($shards)) as Box<dyn Target>
        }
    }};
}

/// An empty target for `name`, or `None` if the name is unknown.
pub fn build(name: &str, shards: usize) -> Option<Box<dyn Target>> {
    let store = |arch| -> Box<dyn Target> {
        Box::new(Store::new(crate::Config {
            arch,
            shards,
            ..crate::Config::default()
        }))
    };
    Some(match name {
        "plain-copy" => Box::new(PlainCopy::new(shards)),
        "plainstore" => Box::new(PlainStore::new(shards)),
        "plainstore-acct" => Box::new(PlainAcct(PlainStore::new(shards))),
        "plainstore-entry" => Box::new(PlainEntry::new(shards)),
        "store-a" => store(crate::Arch::A),
        "store-b" => store(crate::Arch::B),
        "store-c" => store(crate::Arch::C),
        "store-off" => Box::new(Store::new(crate::Config {
            shards,
            mode: crate::Mode::RamNoPin,
            ..crate::Config::default()
        })),
        "model-a" => ladder!(MODEL_A, shards),
        "model-b" => ladder!(MODEL_B, shards),
        "ladder:0" => ladder!(rung(0), shards),
        "ladder:1" => ladder!(rung(1), shards),
        "ladder:2" => ladder!(rung(2), shards),
        "ladder:3" => ladder!(rung(3), shards),
        "ladder:4" => ladder!(rung(4), shards),
        "ladder:5" => ladder!(rung(5), shards),
        "ladder:6" => ladder!(rung(6), shards),
        "ladder:7" => ladder!(rung(7), shards),
        "ladder:8" => ladder!(rung(8), shards),
        "ladder:9" => ladder!(rung(9), shards),
        "ladder:10" => ladder!(rung(10), shards),
        "ladder:11" => ladder!(rung(11), shards),
        "ladder:12" => ladder!(rung(12), shards),
        "ladder:13" => ladder!(rung(13), shards),
        "ladder:14" => ladder!(rung(14), shards),
        "only:extra_hash" => ladder!(only(EXTRA_HASH), shards),
        "only:temp_alloc" => ladder!(only(TEMP_ALLOC), shards),
        "only:extra_lock" => ladder!(only(EXTRA_LOCK), shards),
        "only:dup_lookup" => ladder!(only(DUP_LOOKUP), shards),
        "only:pin" => ladder!(only(PIN), shards),
        "only:big_entry" => ladder!(only(BIG_ENTRY), shards),
        "only:version" => ladder!(only(VERSION), shards),
        "only:clean_copy" => ladder!(only(CLEAN_COPY), shards),
        "only:reply_acct" => ladder!(only(REPLY_ACCT), shards),
        "only:global_acct" => ladder!(only(GLOBAL_ACCT), shards),
        "only:promo_meta" => ladder!(only(PROMO_META), shards),
        "only:wrapper" => ladder!(only(WRAPPER), shards),
        "only:calls" => ladder!(only(CALLS), shards),
        "only:dispatch" => ladder!(only(DISPATCH), shards),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_configuration_stores_and_returns_values() {
        let c = Client::new(usize::MAX);
        for name in names() {
            let t = build(&name, 64).unwrap();
            for i in 0..100u32 {
                t.set(&c, &i.to_le_bytes(), &[i as u8; 8]);
                t.set(&c, &i.to_le_bytes(), &[i as u8; 16]);
                t.get(&c, &i.to_le_bytes());
            }
            assert_eq!(c.reply_bytes(), 0, "{name} leaked reply bytes");
        }
        assert_eq!(rung(MECHANISMS.len()), (1 << MECHANISMS.len()) - 1);
        let slot = |v: usize| std::mem::size_of::<Box<[u8]>>() + v;
        eprintln!(
            "[ablation] map slot: {} B with Bytes values, {} B with shard::Entry",
            slot(std::mem::size_of::<Bytes>()),
            slot(std::mem::size_of::<Entry>())
        );
        assert!(flags_of("ladder:15").is_none() && build("nope", 64).is_none());
    }
}
