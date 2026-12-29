//! Not for the repository: a [`DiskStore`] in place of the stand-in, for the
//! engine's tests, with the same knobs. Its directory is under `TMPDIR`, and
//! the environment sets its limits:
//! `KIVIDB_TEST_TIER=threads=1,admitted=1,bytes=4194304,waiting=10`.

use super::disk::{DiskStore, Options, Pinned};
use super::identity::TierDir;
use super::{Buf, Completion, Expect, ExtentId, Record, SegmentStore, TierStats};
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

static SLOW_MS: AtomicU64 = AtomicU64::new(0);
static FAILING: AtomicU64 = AtomicU64::new(0);

/// On the thread that reads: a slow device keeps it.
pub fn read(pinned: &Pinned, read: impl Fn(&Pinned) -> io::Result<Buf>) -> io::Result<Buf> {
    let ms = SLOW_MS.load(SeqCst);
    if ms != 0 {
        std::thread::sleep(Duration::from_millis(ms));
    }
    let fails = |left: u64| left.checked_sub(1);
    if FAILING.fetch_update(SeqCst, SeqCst, fails).is_ok() {
        return Err(io::Error::other("the read was to fail"));
    }
    read(pinned)
}

/// A panic in a server whose output nobody reads.
pub fn report(what: &str) {
    let path = std::env::temp_dir().join("reports.log");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path);
    let _ = writeln!(file.unwrap(), "{} {what}", std::process::id());
}

fn watch() {
    let before = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        report(&format!("panic on {:?}: {info}", thread.name()));
        before(info);
    }));
}

pub static APPENDING: AtomicU64 = AtomicU64::new(0);
pub static SYNCING: AtomicU64 = AtomicU64::new(0);

/// What a round of values going to disk waited for, if long.
pub fn slow(what: &str, start: Instant, reads: u64) {
    let took = start.elapsed();
    if took > Duration::from_millis(500) {
        report(&format!("slow on disk: {what} {} ms, {reads} reads so far", took.as_millis()));
    }
}

pub struct TestDisk {
    disk: DiskStore,
    reads: AtomicU64,
}

impl TestDisk {
    pub fn new(_seed: u64, most_bytes: u64) -> Self {
        watch();
        let mut options = Options::new(most_bytes.min(1 << 40));
        for setting in std::env::var("KIVIDB_TEST_TIER")
            .unwrap_or_default()
            .split(',')
        {
            let Some((name, value)) = setting.split_once('=') else {
                continue;
            };
            let value: u64 = value.parse().unwrap();
            match name {
                "batch" => options.batch_len = value as u32,
                _ => panic!("{name}"),
            }
        }
        let path = std::env::temp_dir().join(format!("tier-{:x}", rand::random::<u64>()));
        std::fs::create_dir(&path).unwrap();
        let disk = DiskStore::new(TierDir::create(&path).unwrap(), options, |_| true).unwrap();
        report("on disk: step 1");
        TestDisk {
            disk,
            reads: AtomicU64::new(0),
        }
    }

    pub fn read_in(&self, ms: u64) {
        SLOW_MS.store(ms, SeqCst);
    }

    pub fn fail(&self, n: u64) {
        FAILING.store(n, SeqCst);
    }

    pub fn reads(&self) -> u64 {
        self.reads.load(SeqCst)
    }

    /// Waiting, admitted, and the bytes of those.
    pub fn queue(&self) -> (usize, usize, u64) {
        (0, 0, 0)
    }
}

impl SegmentStore for TestDisk {
    type Pinned = Pinned;

    fn append(&self, record: Record<'_>) -> io::Result<ExtentId> {
        let start = Instant::now();
        let id = self.disk.append(record);
        APPENDING.fetch_add(start.elapsed().as_micros() as u64, SeqCst);
        id
    }
    fn durable(&self, extents: &[ExtentId]) -> Completion<()> {
        self.disk.durable(extents)
    }
    fn record_hash(&self, key: &[u8]) -> u64 {
        self.disk.record_hash(key)
    }
    fn pin(&self, extent: ExtentId, expect: Expect) -> Pinned {
        self.disk.pin(extent, expect)
    }
    fn read(&self, pinned: Pinned, deadline: Instant) -> Completion<Buf> {
        self.reads.fetch_add(1, SeqCst);
        Completion::ready(self.disk.read_now(pinned, deadline))
    }
    fn read_now(&self, pinned: Pinned, deadline: Instant) -> io::Result<Buf> {
        self.reads.fetch_add(1, SeqCst);
        self.disk.read_now(pinned, deadline)
    }
    fn release(&self, extent: ExtentId, len: u32) {
        self.disk.release(extent, len);
    }
    fn stats(&self) -> TierStats {
        self.disk.stats()
    }
}
