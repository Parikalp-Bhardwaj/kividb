//! Synchronization primitives that take part in the protocol. Under
//! `--cfg loom` they come from loom so its scheduler can explore them;
//! statistics and reply accounting use plain std atomics in both builds.

#[cfg(loom)]
pub use loom::sync::atomic::{AtomicBool, AtomicU32, Ordering};
#[cfg(loom)]
pub use loom::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

#[cfg(not(loom))]
pub use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
#[cfg(not(loom))]
pub use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
