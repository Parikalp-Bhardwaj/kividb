//! Milliseconds since the Unix epoch, or a fixed time a test sets.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

static FIXED: AtomicU64 = AtomicU64::new(0);

pub fn now() -> u64 {
    match FIXED.load(Relaxed) {
        0 => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64,
        t => t,
    }
}

pub fn set(ms: u64) {
    FIXED.store(ms, Relaxed);
}
