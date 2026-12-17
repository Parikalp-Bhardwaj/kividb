//! Architectures B and C: cold-aware handlers, no pre-check
//! (COLD-AWARE-HANDLER-DESIGN.md).
//!
//! Every command looks each key up once, under its shard lock. A hot value
//! is served there, as in a RAM-only store. A cold value is captured there:
//! its logical version and an extent ref taken while the index still owns
//! one. The lock is dropped and the immutable record is read.
//!
//! - GET and MGET linearize at the capture. The record cannot change and
//!   cannot be freed while the ref is held, so the bytes read are the value
//!   the key had at that moment, whatever happens to the key afterwards.
//! - INCR and APPEND write under the shard write lock, from the hot value or
//!   from fetched bytes whose version is still the key's. Otherwise they
//!   capture again. The write happens once, after the check, under the lock.
//! - C pins the key before its `max_rounds`-th capture. With the pin held
//!   the key can only become hot or absent, so that capture is the last.

use std::time::Instant;

use crate::command::{keep_charges, parse_int, ColdRef, Fetched, Out};
use crate::pin::KeyPins;
use crate::reply::{Client, Reply, Reservation, Value};
use crate::shard::{Guards, ShardMap, Val};
use crate::stats::inc;
use crate::sync::{AtomicBool, Ordering};
use crate::tier::ExtentId;
use crate::{hash_key, Arch, Bytes, Cmd, Error, Store};

enum Found {
    Value(Option<Bytes>),
    Cold(ColdRef),
}

impl Store {
    pub(crate) fn run_cold_aware<'c>(&self, c: &'c Client, arch: Arch, cmd: Cmd, cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        match cmd {
            Cmd::Get(key) => self.cold_get(c, key, cancel),
            Cmd::MGet(keys) => self.cold_mget(c, keys, cancel),
            Cmd::Incr(..) | Cmd::Append(..) => self.cold_rmw(c, arch, cmd, cancel),
            Cmd::Set(key, v) => {
                let shard = self.shard_of(hash_key(key));
                let mut g = self.shards[shard].lock.write().unwrap();
                g.admit(key, v.len())?;
                g.write(&*self.tier, key, v);
                drop(g);
                c.charge(Value::Ok, None)
            }
            Cmd::Del(key) => {
                let shard = self.shard_of(hash_key(key));
                let removed = self.shards[shard].lock.write().unwrap().remove(&*self.tier, key);
                c.charge(Value::Int(removed as i64), None)
            }
            Cmd::MSet(_) => {
                let (_, shards) = self.locate(&cmd);
                match self.handle(&cmd, &shards, None)? {
                    Out::Done(v) => c.charge(v, None),
                    Out::Retry => unreachable!("blind writes never retry"),
                }
            }
        }
    }

    /// Must run under the shard lock that shows `e` cold: the index's own
    /// ref is what makes taking another one safe.
    fn capture(&self, idx: usize, ext: ExtentId, len: u32, ver: u64, promote: bool) -> ColdRef {
        inc(&self.stats.precheck_cold);
        if !cfg!(feature = "mut_capture_no_ref") {
            self.tier.add_ref(ext);
        }
        ColdRef {
            idx,
            ext,
            ver,
            len,
            promote,
        }
    }

    fn look(&self, map: &ShardMap, key: &[u8], idx: usize) -> Found {
        match map.map.get(key) {
            None => Found::Value(None),
            Some(e) => match e.val {
                Val::Hot { ref bytes, .. } => Found::Value(Some(bytes.clone())),
                Val::Cold { ext, len } => Found::Cold(self.capture(idx, ext, len, e.ver, self.wants_promotion(e))),
            },
        }
    }

    /// Reserves the reply bytes, reads the captured records with no lock
    /// held, and releases the refs. Nothing is changed on any error.
    fn read_captured<'c>(
        &self,
        c: &'c Client,
        cmd: &Cmd,
        shards: &[usize],
        cold: Vec<ColdRef>,
        cancel: Option<&AtomicBool>,
        deadline: &mut Option<Instant>,
    ) -> Result<(Vec<Fetched>, Reservation<'c>), Error> {
        if cfg!(feature = "mut_capture_no_ref") {
            for r in &cold {
                self.tier.add_ref(r.ext);
            }
        }
        let mut held = match self.reserve(c, cold.iter().map(|r| r.len as usize).sum()) {
            Ok(r) => r,
            Err(e) => {
                inc(&self.stats.reply_limited);
                self.drop_refs(cold);
                return Err(e);
            }
        };
        let mut fetched = self.fetch(cmd, cold, cancel, deadline, Some(&mut held.global))?;
        if cancel.is_some_and(|x| x.load(Ordering::SeqCst)) {
            inc(&self.stats.cancelled);
            return Err(Error::Cancelled);
        }
        self.install(cmd, shards, &mut fetched);
        Ok((fetched, held))
    }

    fn cold_get<'c>(&self, c: &'c Client, key: &[u8], cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        let shard = self.shard_of(hash_key(key));
        let found = self.look(&self.shards[shard].lock.read().unwrap(), key, 0);
        let cold = match found {
            Found::Value(Some(b)) => return c.charge(Value::Bulk(b), None),
            Found::Value(None) => return c.charge(Value::Nil, None),
            Found::Cold(r) => r,
        };
        let (mut fetched, mut held) = self.read_captured(c, &Cmd::Get(key), &[shard], vec![cold], cancel, &mut None)?;
        inc(&self.stats.direct_replies);
        keep_charges(&mut fetched, &mut held.global);
        c.charge(Value::Bulk(fetched.pop().unwrap().bytes), Some(held))
    }

    /// All keys are looked up while every shard lock involved is held, so
    /// hot values and captured versions come from one moment.
    fn cold_mget<'c>(&self, c: &'c Client, keys: &[&[u8]], cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        let cmd = Cmd::MGet(keys);
        let (_, shards) = self.locate(&cmd);
        let mut vals = Vec::with_capacity(keys.len());
        let mut cold = Vec::new();
        let mut keep = |f: Found| match f {
            Found::Value(v) => vals.push(v),
            Found::Cold(r) => {
                vals.push(None);
                cold.push(r);
            }
        };
        if cfg!(feature = "mut_mget_unlocked") {
            for (i, k) in keys.iter().enumerate() {
                keep(self.look(&self.shards[shards[i]].lock.read().unwrap(), k, i));
            }
        } else {
            let g = Guards::read(&self.shards, &shards);
            for (i, k) in keys.iter().enumerate() {
                keep(self.look(g.get(shards[i]), k, i));
            }
        }
        if cold.is_empty() {
            return c.charge(Value::Multi(vals), None);
        }
        let (mut fetched, mut held) = self.read_captured(c, &cmd, &shards, cold, cancel, &mut None)?;
        keep_charges(&mut fetched, &mut held.global);
        for f in fetched {
            vals[f.idx] = Some(f.bytes);
        }
        inc(&self.stats.direct_replies);
        c.charge(Value::Multi(vals), Some(held))
    }

    fn cold_rmw<'c>(&self, c: &'c Client, arch: Arch, cmd: Cmd, cancel: Option<&AtomicBool>) -> Result<Reply<'c>, Error> {
        // The command's protocol, not the store's: in a mixed store they differ.
        let pins_late = if cfg!(feature = "mut_mixed_store_arch") { self.cfg.arch == Arch::C } else { arch == Arch::C };
        let key = cmd.key(0);
        let hashes = [hash_key(key)];
        let shard = self.shard_of(hashes[0]);
        let mut fetched: Option<Fetched> = None;
        let mut held = None;
        let mut pins: Option<(KeyPins, Instant)> = None;
        let mut captures = 0;
        let mut deadline = None;
        let mut charge = None;
        loop {
            let mut g = self.shards[shard].lock.write().unwrap();
            let now = match g.map.get(key) {
                None => Found::Value(None),
                Some(e) => match e.val {
                    Val::Hot { ref bytes, .. } => Found::Value(Some(bytes.clone())),
                    Val::Cold { ext, len } => Found::Cold(ColdRef {
                        idx: 0,
                        ext,
                        ver: e.ver,
                        len,
                        promote: false,
                    }),
                },
            };
            let cur = match (now, fetched.take()) {
                (Found::Value(v), _) => v,
                (Found::Cold(now), Some(f)) if f.ver == now.ver || cfg!(feature = "mut_rmw_no_version_check") => {
                    charge = f.charge;
                    Some(f.bytes)
                }
                (Found::Cold(now), stale) => {
                    if let Some(f) = stale {
                        inc(&self.stats.retries);
                        if pins.is_some() {
                            // Pinned since before the last capture: only a
                            // demotion could have made the key cold again.
                            inc(&self.stats.cold_in_handler);
                            return Err(Error::ColdInHandler);
                        }
                        if cfg!(feature = "mut_rmw_double_apply") {
                            self.apply(&mut g, &cmd, Some(f.bytes))?;
                            continue;
                        }
                    }
                    if pins_late && pins.is_none() && captures + 1 >= self.cfg.max_rounds {
                        drop(g);
                        inc(&self.stats.fallbacks);
                        let table = (!cfg!(feature = "mut_c_skip_pin")).then_some(&self.pins);
                        pins = Some((KeyPins::take(table, &hashes), Instant::now()));
                        continue;
                    }
                    let r = self.capture(0, now.ext, now.len, now.ver, false);
                    drop(g);
                    captures += 1;
                    self.stats.max_rounds.fetch_max(captures as u64, std::sync::atomic::Ordering::Relaxed);
                    let (mut f, r) = match self.read_captured(c, &cmd, &[shard], vec![r], cancel, &mut deadline) {
                        Ok(x) => x,
                        Err(e) => {
                            if cfg!(feature = "mut_failed_rmw_applies") && matches!(e, Error::Io | Error::Corrupt) {
                                let _ = self.apply(&mut self.shards[shard].lock.write().unwrap(), &cmd, None);
                            }
                            return Err(e);
                        }
                    };
                    fetched = f.pop();
                    held = Some(r);
                    continue;
                }
            };
            let v = self.apply(&mut g, &cmd, cur);
            drop(g);
            drop(charge);
            drop(held);
            if let Some((_, since)) = pins {
                let ns = since.elapsed().as_nanos() as u64;
                self.stats.fallback_pin_ns_max.fetch_max(ns, std::sync::atomic::Ordering::Relaxed);
            }
            return c.charge(v?, None);
        }
    }

    fn apply(&self, g: &mut ShardMap, cmd: &Cmd, cur: Option<Bytes>) -> Result<Value, Error> {
        let tier = &*self.tier;
        match *cmd {
            Cmd::Incr(k, by) => {
                let old = match cur {
                    None => 0,
                    Some(b) => parse_int(&b)?,
                };
                let n = old.checked_add(by).ok_or(Error::Overflow)?;
                let v = n.to_string().into_bytes();
                g.admit(k, v.len())?;
                g.write(tier, k, v.into());
                Ok(Value::Int(n))
            }
            Cmd::Append(k, tail) => {
                let mut v = cur.map_or_else(Vec::new, |b| b.to_vec());
                v.extend_from_slice(tail);
                let len = v.len() as i64;
                g.admit(k, v.len())?;
                g.write(tier, k, v.into());
                Ok(Value::Int(len))
            }
            _ => unreachable!("not a read-modify-write"),
        }
    }
}
