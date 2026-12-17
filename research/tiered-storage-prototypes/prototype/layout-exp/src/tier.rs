//! An in-memory stand-in for the disk tier: immutable records of
//! `(key, version, value)` with refcounted ids. An id is reused only after
//! its last ref goes, so a held ref pins both the record and its identity.
//! Not index memory: everything here runs with allocation counting paused.

use std::sync::Mutex;

use crate::count::paused;
use crate::Bytes;

pub type ExtentId = u32;

struct Record {
    refs: u32,
    key: Box<[u8]>,
    ver: u64,
    value: Box<[u8]>,
}

#[derive(Default)]
struct Table {
    slots: Vec<Option<Record>>,
    free: Vec<ExtentId>,
}

#[derive(Default)]
pub struct Tier {
    table: Mutex<Table>,
}

impl Tier {
    /// A new record with one ref, the index's once installed.
    pub fn write(&self, key: &[u8], ver: u64, value: &[u8]) -> ExtentId {
        paused(|| {
            let rec = Record {
                refs: 1,
                key: key.into(),
                ver,
                value: value.into(),
            };
            let mut t = self.table.lock().unwrap();
            match t.free.pop() {
                Some(id) => {
                    t.slots[id as usize] = Some(rec);
                    id
                }
                None => {
                    t.slots.push(Some(rec));
                    (t.slots.len() - 1) as ExtentId
                }
            }
        })
    }

    pub fn add_ref(&self, id: ExtentId) {
        let mut t = self.table.lock().unwrap();
        let rec = t.slots[id as usize].as_mut().expect("ref on a freed extent");
        rec.refs += 1;
    }

    pub fn release(&self, id: ExtentId) {
        paused(|| {
            let mut t = self.table.lock().unwrap();
            let slot = &mut t.slots[id as usize];
            let rec = slot.as_mut().expect("release of a freed extent");
            rec.refs -= 1;
            if rec.refs == 0 {
                *slot = None;
                t.free.push(id);
            }
        })
    }

    /// The record's value, checked to be exactly `(key, ver)`.
    pub fn read(&self, id: ExtentId, key: &[u8], ver: u64) -> Bytes {
        let t = self.table.lock().unwrap();
        let rec = t.slots[id as usize].as_ref().expect("read of a freed extent");
        assert!(&*rec.key == key && rec.ver == ver, "extent {id} is not ({key:?}, {ver})");
        rec.value[..].into()
    }

    pub fn refs(&self, id: ExtentId) -> u32 {
        let t = self.table.lock().unwrap();
        t.slots[id as usize].as_ref().map_or(0, |r| r.refs)
    }

    /// Live extents and the refs they hold, in total.
    pub fn live(&self) -> (usize, u64) {
        let t = self.table.lock().unwrap();
        t.slots.iter().flatten().fold((0, 0), |(n, r), rec| (n + 1, r + rec.refs as u64))
    }
}
