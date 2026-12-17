//! `run_command`: pin → pre-check → (fetch → install or direct reply) →
//! handler → unpin, in bounded rounds, then a synchronous fallback.

use std::ops::Deref;
use std::time::Instant;

use crate::pin::KeyPins;
use crate::reply::{Charge, Client, Reply, Value};
use crate::shard::{Entry, Guards, Val};
use crate::stats::inc;
use crate::sync::{AtomicBool, Ordering};
use crate::tier::{ExtentId, Wait};
use crate::{hash_key, Arch, Bytes, Error, Mode, PinKind, Promote, Store};

#[derive(Clone)]
pub enum Cmd<'a> {
    Get(&'a [u8]),
    Set(&'a [u8], Bytes),
    Del(&'a [u8]),
    Incr(&'a [u8], i64),
    Append(&'a [u8], &'a [u8]),
    MGet(&'a [&'a [u8]]),
    MSet(&'a [(&'a [u8], Bytes)]),
}

impl Cmd<'_> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Cmd::MGet(keys) => keys.len(),
            Cmd::MSet(pairs) => pairs.len(),
            _ => 1,
        }
    }

    pub(crate) fn key(&self, i: usize) -> &[u8] {
        match self {
            Cmd::Get(k) | Cmd::Set(k, _) | Cmd::Del(k) | Cmd::Incr(k, _) | Cmd::Append(k, _) => k,
            Cmd::MGet(keys) => keys[i],
            Cmd::MSet(pairs) => pairs[i].0,
        }
    }

    /// The index into `Config::mixed`.
    pub(crate) fn kind(&self) -> usize {
        match self {
            Cmd::Get(_) => 0,
            Cmd::Set(..) => 1,
            Cmd::Del(_) => 2,
            Cmd::Incr(..) => 3,
            Cmd::Append(..) => 4,
            Cmd::MGet(_) => 5,
            Cmd::MSet(_) => 6,
        }
    }

    /// Overwrites without reading: never needs a fetch.
    fn blind(&self) -> bool {
        matches!(self, Cmd::Set(..) | Cmd::Del(_) | Cmd::MSet(_))
    }

    fn rmw(&self) -> bool {
        matches!(self, Cmd::Incr(..) | Cmd::Append(..))
    }
}

/// A slice that needs no allocation for single-key commands.
pub(crate) enum Buf<T: Copy> {
    One([T; 1]),
    Many(Vec<T>),
}

impl<T: Copy> Deref for Buf<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        match self {
            Buf::One(a) => a,
            Buf::Many(v) => v,
        }
    }
}

pub(crate) struct ColdRef {
    pub idx: usize,
    pub ext: ExtentId,
    pub ver: u64,
    pub len: u32,
    pub promote: bool,
}

pub(crate) struct Fetched {
    pub idx: usize,
    pub ver: u64,
    pub bytes: Bytes,
    pub promote: bool,
    /// The global charge covering `bytes`, until they are installed or
    /// handed to a reply.
    pub charge: Option<Charge>,
}

/// Moves the charges of bytes that go into a reply onto its reservation.
pub(crate) fn keep_charges(fetched: &mut [Fetched], held: &mut Charge) {
    for f in fetched {
        if let Some(c) = f.charge.take() {
            held.absorb(c);
        }
    }
}

#[derive(Default)]
struct PreCheck {
    cold: Vec<ColdRef>,
    /// (key index, entry id), only for `PinKind::Entry`.
    entry_pins: Vec<(usize, u64)>,
}

impl PreCheck {
    fn cold_bytes(&self) -> usize {
        self.cold.iter().map(|c| c.len as usize).sum()
    }
}

pub(crate) enum Out {
    Done(Value),
    /// A cold value changed between fetch and handler; run another round.
    Retry,
}

impl Store {
    pub fn run<'c>(&self, c: &'c Client, cmd: Cmd) -> Result<Reply<'c>, Error> {
        self.run_cancellable(c, cmd, None)
    }

    /// `cancel` stands in for the client going away while its fetch is in
    /// flight. The wait for the read stops; the read itself completes and
    /// releases what it holds.
    pub fn run_cancellable<'c>(
        &self,
        c: &'c Client,
        cmd: Cmd,
        cancel: Option<&AtomicBool>,
    ) -> Result<Reply<'c>, Error> {
        let arch = match self.cfg.arch {
            Arch::Mixed => self.cfg.mixed[cmd.kind()],
            arch => arch,
        };
        self.run_as(c, arch, cmd, cancel)
    }

    /// Runs one command with protocol `arch` (A, B or C), whatever the
    /// store's `Config::arch`: all three can share one store.
    #[inline]
    pub fn run_as<'c>(&self, c: &'c Client, arch: Arch, cmd: Cmd, cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        if self.cfg.max_memory.is_none() {
            return self.run_once(c, arch, cmd, cancel);
        }
        self.run_strict(c, arch, cmd, cancel)
    }

    #[inline(never)]
    fn run_strict<'c>(&self, c: &'c Client, arch: Arch, cmd: Cmd, cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        let r = self.run_once(c, arch, cmd.clone(), cancel);
        // A refused write changed nothing, so it may run again once values
        // that only the store still holds are freed.
        if matches!(r, Err(Error::OutOfMemory)) && self.reap_retained() > 0 {
            return self.run_once(c, arch, cmd, cancel);
        }
        r
    }

    fn run_once<'c>(&self, c: &'c Client, arch: Arch, cmd: Cmd, cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        debug_assert!(arch != Arch::Mixed);
        if arch != Arch::A {
            return self.run_cold_aware(c, arch, cmd, cancel);
        }
        let (hashes, shards) = self.locate(&cmd);
        let mut owed = 0;
        let mut deadline = None;
        for round in 1..=self.cfg.max_rounds {
            if round > 1 {
                self.stats.max_rounds.fetch_max(round as u64, std::sync::atomic::Ordering::Relaxed);
            }
            let mut pins = Some(self.key_pins(&hashes));
            let pre = self.precheck(&cmd, &shards);
            if pre.cold.is_empty() {
                if cfg!(feature = "mut_early_unpin") {
                    pins.take();
                }
                let out = self.handle(&cmd, &shards, None);
                self.entry_unpin(&cmd, &shards, &pre.entry_pins);
                drop(pins);
                let v = match out? {
                    Out::Done(v) => v,
                    Out::Retry => unreachable!("plain handlers never retry"),
                };
                if owed > 0 {
                    self.reserve(c, owed)?;
                }
                return c.charge(v, None);
            }
            // Nothing is held across the I/O: not the shard lock, not the
            // pin. Only the extent reader refs taken above.
            self.entry_unpin(&cmd, &shards, &pre.entry_pins);
            drop(pins);
            // Reserve first, so a refused command has read and changed nothing.
            let mut held = if cfg!(feature = "mut_charge_after_effect") && cmd.rmw() {
                owed = pre.cold_bytes();
                None
            } else {
                match self.reserve(c, pre.cold_bytes()) {
                    Ok(r) => Some(r),
                    Err(e) => {
                        inc(&self.stats.reply_limited);
                        self.drop_refs(pre.cold);
                        return Err(e);
                    }
                }
            };
            let mut fetched = self.fetch(&cmd, pre.cold, cancel, &mut deadline, held.as_mut().map(|h| &mut h.global))?;
            if cancel.is_some_and(|x| x.load(Ordering::SeqCst)) {
                inc(&self.stats.cancelled);
                return Err(Error::Cancelled);
            }
            self.install(&cmd, &shards, &mut fetched);
            if cmd.rmw() {
                // Re-dispatch: the unchanged handler runs next round, pinned.
                continue;
            }
            match self.handle(&cmd, &shards, Some(&fetched))? {
                Out::Done(v) => {
                    inc(&self.stats.direct_replies);
                    if let Some(h) = held.as_mut() {
                        keep_charges(&mut fetched, &mut h.global);
                    }
                    return c.charge(v, held);
                }
                Out::Retry => inc(&self.stats.retries),
            }
        }
        self.fallback(c, &cmd, &hashes, &shards, &mut deadline)
    }

    pub(crate) fn locate(&self, cmd: &Cmd) -> (Buf<u64>, Buf<usize>) {
        let hashes = match cmd.len() {
            1 => Buf::One([hash_key(cmd.key(0))]),
            n => Buf::Many((0..n).map(|i| hash_key(cmd.key(i))).collect()),
        };
        let shards = match &hashes {
            Buf::One([h]) => Buf::One([self.shard_of(*h)]),
            Buf::Many(v) => Buf::Many(v.iter().map(|h| self.shard_of(*h)).collect()),
        };
        (hashes, shards)
    }

    /// Test hook: runs a command straight through the fallback path.
    #[doc(hidden)]
    pub fn run_fallback<'c>(&self, c: &'c Client, cmd: Cmd) -> Result<Reply<'c>, Error> {
        let (hashes, shards) = self.locate(&cmd);
        self.fallback(c, &cmd, &hashes, &shards, &mut None)
    }

    pub(crate) fn key_pins<'a>(&'a self, hashes: &'a [u64]) -> KeyPins<'a> {
        let on = self.cfg.mode != Mode::RamNoPin
            && self.cfg.pins == PinKind::Key
            && !(cfg!(feature = "mut_mixed_a_no_pin") && self.cfg.arch != Arch::A);
        KeyPins::take(on.then_some(&self.pins), hashes)
    }

    /// Looks at each key under its shard's read lock, one key at a time.
    /// A cold key gets an extent reader ref while that lock is held, so the
    /// index's own ref is still there and the extent cannot be freed first.
    fn precheck(&self, cmd: &Cmd, shards: &[usize]) -> PreCheck {
        let mut pre = PreCheck::default();
        if cmd.blind() {
            return pre;
        }
        let entry_pins = self.cfg.pins == PinKind::Entry && self.cfg.mode != Mode::RamNoPin;
        for i in 0..cmd.len() {
            let g = self.shards[shards[i]].lock.read().unwrap();
            let Some(e) = g.map.get(cmd.key(i)) else {
                continue;
            };
            match e.val {
                Val::Cold { ext, len } => {
                    inc(&self.stats.precheck_cold);
                    if !cfg!(feature = "mut_precheck_no_ref") {
                        self.tier.add_ref(ext);
                    }
                    let promote = cmd.rmw() || self.wants_promotion(e);
                    pre.cold.push(ColdRef {
                        idx: i,
                        ext,
                        ver: e.ver,
                        len,
                        promote,
                    });
                }
                Val::Hot { .. } if entry_pins => {
                    e.entry_pins.fetch_add(1, Ordering::Relaxed);
                    pre.entry_pins.push((i, e.id));
                }
                Val::Hot { .. } => {}
            }
        }
        pre
    }

    /// The read promotion policy. `OnSecondMiss` sets the ghost bit, so call
    /// it once per cold read, under the shard lock.
    pub(crate) fn wants_promotion(&self, e: &Entry) -> bool {
        match self.cfg.promote {
            Promote::Never => false,
            Promote::Always => true,
            Promote::OnSecondMiss => e.missed.swap(true, Ordering::Relaxed),
        }
    }

    fn entry_unpin(&self, cmd: &Cmd, shards: &[usize], pins: &[(usize, u64)]) {
        for &(i, id) in pins {
            let g = self.shards[shards[i]].lock.read().unwrap();
            // A replaced entry took its pin with it, as a stale EntryRef would.
            if let Some(e) = g.map.get(cmd.key(i)).filter(|e| e.id == id) {
                e.entry_pins.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn drop_refs(&self, cold: Vec<ColdRef>) {
        if !cfg!(feature = "mut_precheck_no_ref") {
            for c in cold {
                self.tier.release(c.ext);
            }
        }
    }

    /// The tier reads, one key at a time, with no shard lock or pin held.
    /// Stops at the first error; releases every reader ref either way.
    /// `deadline` is the command's: set by its first fetch, shared by every
    /// key, round and retry after it. Each read takes its share of `held`.
    pub(crate) fn fetch(
        &self,
        cmd: &Cmd,
        cold: Vec<ColdRef>,
        cancel: Option<&AtomicBool>,
        deadline: &mut Option<Instant>,
        mut held: Option<&mut Charge>,
    ) -> Result<Vec<Fetched>, Error> {
        if deadline.is_none() || cfg!(feature = "mut_deadline_per_round") {
            *deadline = self.cfg.read_timeout.map(|t| Instant::now() + t);
        }
        let wait = Wait {
            cancel,
            deadline: *deadline,
        };
        let mut out = Vec::with_capacity(cold.len());
        let mut err = None;
        for c in cold {
            if err.is_none() {
                inc(&self.stats.fetches);
                let mut charge = held.as_deref_mut().map(|h| h.split(c.len as usize));
                let res = if wait.deadline.is_some_and(|d| Instant::now() >= d) {
                    Err(Error::Timeout)
                } else {
                    self.tier.read(c.ext, cmd.key(c.idx), c.ver, wait, &mut charge)
                };
                match res {
                    Ok(bytes) => out.push(Fetched {
                        idx: c.idx,
                        ver: c.ver,
                        bytes,
                        promote: c.promote,
                        charge,
                    }),
                    Err(e) => {
                        self.count_error(e);
                        err = Some(e);
                    }
                }
            }
            if !cfg!(feature = "mut_precheck_no_ref") {
                self.tier.release(c.ext);
            }
        }
        err.map_or(Ok(out), Err)
    }

    pub(crate) fn count_error(&self, e: Error) {
        let st = &self.stats;
        inc(match e {
            Error::Corrupt => &st.corrupt,
            Error::Busy => &st.busy,
            Error::Timeout => &st.timeouts,
            Error::Cancelled => &st.cancelled,
            _ => &st.io_errors,
        });
    }

    /// Promotion: install the fetched bytes only if the key still holds the
    /// same logical version, still cold. The extent then either stays as the
    /// clean copy (the index's ref moves to `clean`) or is released.
    /// An installed value is resident, so its reply charge ends here.
    pub(crate) fn install(&self, cmd: &Cmd, shards: &[usize], fetched: &mut [Fetched]) {
        for f in fetched.iter_mut().filter(|f| f.promote) {
            let key = cmd.key(f.idx);
            let mut g = self.shards[shards[f.idx]].lock.write().unwrap();
            let now = self.clock.load(std::sync::atomic::Ordering::Relaxed);
            match g.map.get_mut(key) {
                Some(e) if e.ver == f.ver && e.is_cold() => {
                    let Val::Cold { ext, .. } = e.val else { unreachable!() };
                    let clean = if self.cfg.keep_clean_copy {
                        Some(ext)
                    } else {
                        self.tier.release(ext);
                        None
                    };
                    e.val = Val::Hot {
                        bytes: f.bytes.clone(),
                        clean,
                    };
                    e.promoted_at = Some(now);
                    g.resident += f.bytes.len() as u64;
                    if !cfg!(feature = "mut_install_keeps_charge") {
                        if let Some(c) = f.charge.take() {
                            c.install();
                        }
                    }
                    inc(&self.stats.installs);
                }
                Some(_) if cfg!(feature = "mut_skip_version_check") => {
                    g.write(&*self.tier, key, f.bytes.clone());
                }
                _ => inc(&self.stats.install_aborted),
            }
        }
    }

    /// The command's handler under its shard lock(s). With `fetched = None`
    /// it is the unchanged synchronous handler: a cold value is a bug (I5).
    /// With fetched values (direct reply, fallback) a cold value of the same
    /// version is served from them.
    pub(crate) fn handle(&self, cmd: &Cmd, shards: &[usize], fetched: Option<&[Fetched]>) -> Result<Out, Error> {
        let tier = &*self.tier;
        let out = match *cmd {
            Cmd::Get(k) => {
                let g = self.shards[shards[0]].lock.read().unwrap();
                match g.map.get(k) {
                    None => Value::Nil,
                    Some(e) => match self.value_of(e, 0, fetched)? {
                        Some(b) => Value::Bulk(b),
                        None => return Ok(Out::Retry),
                    },
                }
            }
            Cmd::Set(k, ref v) => {
                let mut g = self.shards[shards[0]].lock.write().unwrap();
                g.admit(k, v.len())?;
                g.write(tier, k, v.clone());
                Value::Ok
            }
            Cmd::Del(k) => {
                let removed = self.shards[shards[0]].lock.write().unwrap().remove(tier, k);
                Value::Int(removed as i64)
            }
            Cmd::Incr(k, by) => {
                let mut g = self.shards[shards[0]].lock.write().unwrap();
                let cur = match g.map.get(k) {
                    None => 0,
                    Some(e) => match self.value_of(e, 0, fetched)? {
                        Some(b) => parse_int(&b)?,
                        None => return Ok(Out::Retry),
                    },
                };
                let n = cur.checked_add(by).ok_or(Error::Overflow)?;
                let v = n.to_string().into_bytes();
                g.admit(k, v.len())?;
                g.write(tier, k, v.into());
                Value::Int(n)
            }
            Cmd::Append(k, tail) => {
                let mut g = self.shards[shards[0]].lock.write().unwrap();
                let mut v = match g.map.get(k) {
                    None => Vec::new(),
                    Some(e) => match self.value_of(e, 0, fetched)? {
                        Some(b) => b.to_vec(),
                        None => return Ok(Out::Retry),
                    },
                };
                v.extend_from_slice(tail);
                let len = v.len() as i64;
                g.admit(k, v.len())?;
                g.write(tier, k, v.into());
                Value::Int(len)
            }
            Cmd::MGet(keys) => {
                let g = Guards::read(&self.shards, shards);
                let mut vals = Vec::with_capacity(keys.len());
                for (i, k) in keys.iter().enumerate() {
                    vals.push(match g.get(shards[i]).map.get(*k) {
                        None => None,
                        Some(e) => match self.value_of(e, i, fetched)? {
                            Some(b) => Some(b),
                            None => return Ok(Out::Retry),
                        },
                    });
                }
                Value::Multi(vals)
            }
            Cmd::MSet(pairs) => {
                let mut g = Guards::write(&self.shards, shards);
                if self.replies.is_strict() {
                    self.admit_mset(&mut g, pairs, shards)?;
                }
                for (i, (k, v)) in pairs.iter().enumerate() {
                    g.get_mut(shards[i]).write(tier, k, v.clone());
                }
                Value::Ok
            }
        };
        Ok(Out::Done(out))
    }

    /// Strict mode: admits all of an MSET at once, so it is all-or-nothing.
    /// Every value is counted (a duplicate key's earlier value is written
    /// and retired too); the old value and metadata of each key only once.
    fn admit_mset(&self, g: &mut Guards<crate::sync::RwLockWriteGuard<'_, crate::shard::ShardMap>>, pairs: &[(&[u8], Bytes)], shards: &[usize]) -> Result<(), Error> {
        let (mut add, mut frees) = (0, 0);
        for (i, (k, v)) in pairs.iter().enumerate() {
            add += v.len();
            if pairs[..i].iter().all(|(seen, _)| seen != k) {
                let (a, f) = g.get_mut(shards[i]).cost(k, 0);
                add += a;
                frees += f;
            }
        }
        self.replies.admit(add, frees)
    }

    /// `Ok(None)`: cold, and the fetched bytes are not this version.
    fn value_of(&self, e: &Entry, idx: usize, fetched: Option<&[Fetched]>) -> Result<Option<Bytes>, Error> {
        match &e.val {
            Val::Hot { bytes, .. } => Ok(Some(bytes.clone())),
            Val::Cold { .. } => match fetched {
                Some(f) => Ok(f
                    .iter()
                    .find(|f| f.idx == idx && f.ver == e.ver)
                    .map(|f| f.bytes.clone())),
                // A cold-aware handler would return NeedFetch here instead.
                None => {
                    inc(&self.stats.cold_in_handler);
                    Err(Error::ColdInHandler)
                }
            },
        }
    }

    /// After `max_rounds`: keep the keys pinned across the read so the
    /// demoter cannot move them, read with no shard lock held, then run the
    /// handler on the fetched bytes. Writers may still change a key, which
    /// makes it hot or absent; only demotion makes a key cold, so a cold
    /// value at the handler is the version the pre-check saw. The pins are
    /// held for at most the read (bounded by `read_timeout`) plus the handler.
    fn fallback<'c>(
        &self,
        c: &'c Client,
        cmd: &Cmd,
        hashes: &[u64],
        shards: &[usize],
        deadline: &mut Option<Instant>,
    ) -> Result<Reply<'c>, Error> {
        inc(&self.stats.fallbacks);
        let started = Instant::now();
        let pins = self.key_pins(hashes);
        let pre = self.precheck(cmd, shards);
        self.entry_unpin(cmd, shards, &pre.entry_pins);
        let mut held = match self.reserve(c, pre.cold_bytes()) {
            Ok(r) => r,
            Err(e) => {
                inc(&self.stats.reply_limited);
                self.drop_refs(pre.cold);
                return Err(e);
            }
        };
        let out = self.fetch(cmd, pre.cold, None, deadline, Some(&mut held.global)).and_then(|mut f| {
            let out = self.handle(cmd, shards, Some(&f));
            keep_charges(&mut f, &mut held.global);
            out
        });
        drop(pins);
        let held_ns = started.elapsed().as_nanos() as u64;
        self.stats.fallback_pin_ns_max.fetch_max(held_ns, std::sync::atomic::Ordering::Relaxed);
        match out? {
            Out::Done(v) => c.charge(v, (!cmd.rmw()).then_some(held)),
            Out::Retry => {
                inc(&self.stats.cold_in_handler);
                Err(Error::ColdInHandler)
            }
        }
    }
}

pub(crate) fn parse_int(b: &[u8]) -> Result<i64, Error> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::NotInteger)
}
