//! Shared by the integration tests: a store on either backend, with its data
//! directory under `tmp-data/` removed when the store is dropped.
#![allow(dead_code)]

use std::ops::Deref;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use tierpoc::disk::DiskConfig;
use tierpoc::io::IoConfig;
use tierpoc::{Arch, Config, Store, TierKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    Mem,
    Disk,
}

pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> TempDir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let base = std::env::var_os("TIERPOC_DATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tmp-data"));
        let dir = base.join(format!("t{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Small segments so records cross segment ends and 4 KiB blocks often;
/// every write is read back and compared.
pub fn disk_config(dir: &TempDir) -> DiskConfig {
    DiskConfig {
        segment_size: 64 << 10,
        max_disk: 64 << 20,
        io: IoConfig {
            threads: 2,
            verify_writes: true,
            ..IoConfig::default()
        },
        ..DiskConfig::new(&dir.0)
    }
}

pub struct Fixture {
    pub store: Store,
    _dir: Option<TempDir>,
}

impl Deref for Fixture {
    type Target = Store;
    fn deref(&self) -> &Store {
        &self.store
    }
}

pub fn open(b: Backend, cfg: Config) -> Fixture {
    open_with(b, cfg, |d| d)
}

/// The architecture under test: `TIERPOC_ARCH=A|B|C|M`, A by default. M is
/// `Arch::Mixed` with the default table (GET, DEL, APPEND, MSET in C; SET,
/// INCR, MGET in A).
pub fn arch() -> Arch {
    match std::env::var("TIERPOC_ARCH").as_deref() {
        Ok("B") => Arch::B,
        Ok("C") => Arch::C,
        Ok("M") => Arch::Mixed,
        Ok("A") | Err(_) => Arch::A,
        Ok(other) => panic!("TIERPOC_ARCH={other}: expected A, B, C or M"),
    }
}

pub fn open_with(b: Backend, cfg: Config, f: impl FnOnce(DiskConfig) -> DiskConfig) -> Fixture {
    open_arch(b, Config { arch: arch(), ..cfg }, f)
}

/// Like `open_with`, but keeps `cfg.arch`: for tests that cover every
/// architecture in one run.
pub fn open_arch(b: Backend, mut cfg: Config, f: impl FnOnce(DiskConfig) -> DiskConfig) -> Fixture {
    let dir = (b == Backend::Disk).then(TempDir::new);
    if let Some(d) = &dir {
        cfg.tier = TierKind::Disk(f(disk_config(d)));
    }
    Fixture {
        store: Store::new(cfg),
        _dir: dir,
    }
}

pub fn assert_clean(s: &Store) {
    assert!(s.wait_idle(std::time::Duration::from_secs(10)), "tier operations never finished");
    assert!(s.leaks().is_empty(), "{:?}", s.leaks());
}

/// Opens a fault plan's gate when dropped during a panic, so a failing
/// assertion unwinds instead of hanging on an I/O thread held at the gate.
/// Declare it after the store, and inside a scope with gated threads.
pub struct OpenOnDrop<'a>(pub &'a tierpoc::file::FaultPlan);

impl Drop for OpenOnDrop<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.open_gate();
        }
    }
}
