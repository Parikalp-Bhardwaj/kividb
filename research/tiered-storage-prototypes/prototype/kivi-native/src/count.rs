//! A counting wrapper around the system allocator, for the size report.
//! It counts live bytes only while enabled, and never on a thread inside
//! `paused` (the in-memory tier stands in for disk and is not index memory).
//! `usable` is what the allocator really set aside (`malloc_size` on macOS,
//! `malloc_usable_size` on Linux); `requested` is what was asked for.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};

pub struct Counting;

static ENABLED: AtomicBool = AtomicBool::new(false);
static REQUESTED: AtomicI64 = AtomicI64::new(0);
static USABLE: AtomicI64 = AtomicI64::new(0);

thread_local! {
    static PAUSED: Cell<bool> = const { Cell::new(false) };
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn malloc_size(p: *const u8) -> usize;
}

#[cfg(target_os = "linux")]
unsafe extern "C" {
    fn malloc_usable_size(p: *mut u8) -> usize;
}

#[cfg(target_os = "macos")]
fn usable(p: *mut u8, _: Layout) -> usize {
    unsafe { malloc_size(p) }
}

#[cfg(target_os = "linux")]
fn usable(p: *mut u8, _: Layout) -> usize {
    unsafe { malloc_usable_size(p) }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn usable(_: *mut u8, l: Layout) -> usize {
    l.size()
}

fn counted() -> bool {
    ENABLED.load(Relaxed) && !PAUSED.try_with(|p| p.get()).unwrap_or(true)
}

fn note(p: *mut u8, l: Layout, sign: i64) {
    if !p.is_null() && counted() {
        REQUESTED.fetch_add(sign * l.size() as i64, Relaxed);
        USABLE.fetch_add(sign * usable(p, l) as i64, Relaxed);
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        note(p, l, 1);
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        note(p, l, -1);
        unsafe { System.dealloc(p, l) }
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        note(p, l, -1);
        let q = unsafe { System.realloc(p, l, n) };
        if q.is_null() {
            note(p, l, 1);
        } else {
            note(q, Layout::from_size_align(n, l.align()).unwrap(), 1);
        }
        q
    }
}

pub fn enable(on: bool) {
    ENABLED.store(on, Relaxed);
}

/// `(requested, usable)` live bytes counted so far.
pub fn live() -> (i64, i64) {
    (REQUESTED.load(Relaxed), USABLE.load(Relaxed))
}

pub fn paused<R>(f: impl FnOnce() -> R) -> R {
    let was = PAUSED.try_with(|p| p.replace(true)).unwrap_or(true);
    let r = f();
    let _ = PAUSED.try_with(|p| p.set(was));
    r
}
