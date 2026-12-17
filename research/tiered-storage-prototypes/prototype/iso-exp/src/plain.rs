//! The RAM-only baseline: the same shards, hash and value type as `Store`,
//! and nothing else. No pins, no pre-check, no versions, no entry header,
//! no tier, no reply accounting. It prices everything the tiering design
//! adds to the hot path.

use std::collections::HashMap;
use std::sync::RwLock;

use crate::hash::FxBuild;
use crate::{hash_key, Bytes, Error, Value};

type Map = HashMap<Box<[u8]>, Bytes, FxBuild>;

pub struct PlainStore {
    shards: Box<[RwLock<Map>]>,
    shift: u32,
}

impl PlainStore {
    pub fn new(shards: usize) -> PlainStore {
        assert!(shards.is_power_of_two() && shards > 1);
        PlainStore {
            shards: (0..shards).map(|_| RwLock::new(Map::default())).collect(),
            shift: 64 - shards.trailing_zeros(),
        }
    }

    fn shard(&self, key: &[u8]) -> usize {
        (hash_key(key) >> self.shift) as usize
    }

    pub fn get(&self, key: &[u8]) -> Value {
        match self.shards[self.shard(key)].read().unwrap().get(key) {
            Some(v) => Value::Bulk(v.clone()),
            None => Value::Nil,
        }
    }

    pub fn set(&self, key: &[u8], v: impl Into<Bytes>) -> Value {
        let v = v.into();
        let mut g = self.shards[self.shard(key)].write().unwrap();
        match g.get_mut(key) {
            Some(old) => *old = v,
            None => {
                g.insert(key.into(), v);
            }
        }
        Value::Ok
    }

    pub fn del(&self, key: &[u8]) -> Value {
        Value::Int(self.shards[self.shard(key)].write().unwrap().remove(key).is_some() as i64)
    }

    pub fn incr(&self, key: &[u8], by: i64) -> Result<Value, Error> {
        let mut g = self.shards[self.shard(key)].write().unwrap();
        let cur = match g.get(key) {
            None => 0,
            Some(b) => std::str::from_utf8(b)
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Error::NotInteger)?,
        };
        let n = cur.checked_add(by).ok_or(Error::Overflow)?;
        g.insert(key.into(), n.to_string().into_bytes().into());
        Ok(Value::Int(n))
    }

    pub fn append(&self, key: &[u8], tail: &[u8]) -> Value {
        let mut g = self.shards[self.shard(key)].write().unwrap();
        let mut v = g.get(key).map_or_else(Vec::new, |b| b.to_vec());
        v.extend_from_slice(tail);
        let len = v.len() as i64;
        g.insert(key.into(), v.into());
        Value::Int(len)
    }

    fn sorted(&self, keys: impl Iterator<Item = usize>) -> Vec<usize> {
        let mut ids: Vec<usize> = keys.collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    pub fn mget(&self, keys: &[&[u8]]) -> Value {
        let ids = self.sorted(keys.iter().map(|k| self.shard(k)));
        let guards: Vec<_> = ids.iter().map(|&i| self.shards[i].read().unwrap()).collect();
        let at = |k: &[u8]| &guards[ids.binary_search(&self.shard(k)).unwrap()];
        Value::Multi(keys.iter().map(|k| at(k).get(*k).cloned()).collect())
    }

    pub fn mset(&self, pairs: &[(&[u8], Bytes)]) -> Value {
        let ids = self.sorted(pairs.iter().map(|(k, _)| self.shard(k)));
        let mut guards: Vec<_> = ids.iter().map(|&i| self.shards[i].write().unwrap()).collect();
        for (k, v) in pairs {
            guards[ids.binary_search(&self.shard(k)).unwrap()].insert((*k).into(), v.clone());
        }
        Value::Ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_commands() {
        let s = PlainStore::new(4);
        let b = |x: &str| -> Bytes { x.as_bytes().into() };
        assert_eq!(s.get(b"k"), Value::Nil);
        s.set(b"k", b("v1"));
        assert_eq!(s.get(b"k"), Value::Bulk(b("v1")));
        assert_eq!(s.append(b"k", b"23"), Value::Int(4));
        assert_eq!(s.incr(b"k", 1).unwrap_err(), Error::NotInteger);
        assert_eq!(s.incr(b"n", 5).unwrap(), Value::Int(5));
        s.set(b"big", b(&i64::MAX.to_string()));
        assert_eq!(s.incr(b"big", 1).unwrap_err(), Error::Overflow);
        assert_eq!(s.del(b"k"), Value::Int(1));
        assert_eq!(s.del(b"k"), Value::Int(0));
        s.mset(&[(b"a", b("1")), (b"b", b("2")), (b"a", b("3"))]);
        assert_eq!(s.mget(&[b"a", b"b", b"zz"]), Value::Multi(vec![Some(b("3")), Some(b("2")), None]));
    }
}
