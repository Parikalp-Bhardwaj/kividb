// Adapted from KiviDB cb78c223 (AGPL-3.0-only), changed 2026-12-15; see LICENSE and NOTICE.
//! KiviDB's keyspace size classes, copied from `value_slab.rs:94-232`,
//! `:384-396` and `:445-480` (the class arithmetic is exact), and a simpler
//! allocator behind them: each thread owns one slab per class, takes blocks
//! from it without a lock and keeps the blocks it frees on its own list.
//!
//! What is not reproduced: regions and their header slab (1 slab in 256, so
//! +0.39 % of slab bytes, added in the size report), remote-free lists,
//! returning empty slabs to the kernel, and compaction. A block freed on
//! another thread is reused by that thread, not by the slab's owner.

use std::cell::Cell;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

pub const SLAB: usize = 64 << 10;
pub const LARGE_SLAB: usize = 1 << 20;
const LARGE_FEWEST: usize = 40;
const LARGE_STEP: usize = 1025;
const SMALL_MAX_BLOCK: usize = 2048;
const SMALL: usize = 80;
const LARGE: usize = large_count();
pub const CLASSES: usize = SMALL + LARGE;
pub const MAX_BLOCK: usize = large_size(LARGE_FEWEST);

const fn large_size(blocks: usize) -> usize {
    (LARGE_SLAB / blocks) & !15
}

const fn next_blocks(prev: usize) -> usize {
    let cap = prev * LARGE_STEP / 1000;
    let mut blocks = LARGE_FEWEST;
    while large_size(blocks) > cap {
        blocks += 1;
    }
    if large_size(blocks) <= prev {
        blocks -= 1;
    }
    blocks
}

const fn next_large(prev: usize) -> usize {
    let next = large_size(next_blocks(prev));
    let mut page = 4096;
    while page < next {
        if page > prev {
            return page;
        }
        page *= 2;
    }
    next
}

const fn large_count() -> usize {
    let (mut size, mut count) = (2048, 0);
    while size < large_size(LARGE_FEWEST) {
        size = next_large(size);
        count += 1;
    }
    count
}

const LARGE_SIZES: [usize; LARGE] = {
    let mut sizes = [0; LARGE];
    let (mut size, mut i) = (2048, 0);
    while i < LARGE {
        size = next_large(size);
        sizes[i] = size;
        i += 1;
    }
    sizes
};

const LARGE_CLASS: [u16; (MAX_BLOCK - 2048) / 16] = {
    let mut classes = [0; (MAX_BLOCK - 2048) / 16];
    let (mut i, mut class) = (0, 0);
    while i < classes.len() {
        while LARGE_SIZES[class] < 2064 + 16 * i {
            class += 1;
        }
        classes[i] = (SMALL + class) as u16;
        i += 1;
    }
    classes
};

#[inline]
pub fn class_of(size: usize) -> Option<usize> {
    let size = size.max(1);
    Some(if size <= 512 {
        (size - 1) / 16
    } else if size <= SMALL_MAX_BLOCK {
        32 + (size - 513) / 32
    } else if size <= MAX_BLOCK {
        LARGE_CLASS[(size - 2049) / 16] as usize
    } else {
        return None;
    })
}

#[inline]
pub const fn block_size(class: usize) -> usize {
    if class < 32 {
        (class + 1) * 16
    } else if class < SMALL {
        512 + (class - 31) * 32
    } else {
        LARGE_SIZES[class - SMALL]
    }
}

const fn slab_size(class: usize) -> usize {
    if class >= SMALL { LARGE_SLAB } else { SLAB }
}

static SLAB_BYTES: AtomicUsize = AtomicUsize::new(0);
static BLOCK_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Bytes of slabs taken from the system, and of blocks handed out (at class size).
pub fn stats() -> (usize, usize) {
    (SLAB_BYTES.load(Relaxed), BLOCK_BYTES.load(Relaxed))
}

struct Mine {
    next: [Cell<usize>; CLASSES],
    end: [Cell<usize>; CLASSES],
    free: [Cell<usize>; CLASSES],
}

thread_local! {
    static MINE: Mine = const {
        Mine {
            next: [const { Cell::new(0) }; CLASSES],
            end: [const { Cell::new(0) }; CLASSES],
            free: [const { Cell::new(0) }; CLASSES],
        }
    };
}

fn new_slab(class: usize) -> usize {
    let layout = std::alloc::Layout::from_size_align(slab_size(class), 16).unwrap();
    // SAFETY: the layout is not zero-sized.
    let at = unsafe { std::alloc::alloc(layout) };
    if at.is_null() {
        std::alloc::handle_alloc_error(layout);
    }
    SLAB_BYTES.fetch_add(slab_size(class), Relaxed);
    at as usize
}

/// A 16-aligned block of `block_size(class)` bytes.
pub fn alloc(class: usize) -> NonNull<u8> {
    let size = block_size(class);
    BLOCK_BYTES.fetch_add(size, Relaxed);
    let at = MINE.with(|m| {
        let head = m.free[class].get();
        if head != 0 {
            // SAFETY: a free block's first word is the next free block.
            m.free[class].set(unsafe { (head as *const usize).read() });
            return head;
        }
        let mut next = m.next[class].get();
        if next == 0 || next + size > m.end[class].get() {
            next = new_slab(class);
            m.end[class].set(next + slab_size(class));
        }
        m.next[class].set(next + size);
        next
    });
    NonNull::new(at as *mut u8).unwrap()
}

/// # Safety
/// `block` came from `alloc(class)` and is not used again.
pub unsafe fn free(block: NonNull<u8>, class: usize) {
    BLOCK_BYTES.fetch_sub(block_size(class), Relaxed);
    MINE.with(|m| {
        // SAFETY: the block is ours now, at least 16 bytes and 16-aligned.
        unsafe { (block.as_ptr() as *mut usize).write(m.free[class].get()) };
        m.free[class].set(block.as_ptr() as usize);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes_match_kividb_examples() {
        // value_slab.rs:116-119: an entry of 1,051 bytes is in the class of 1,056.
        assert_eq!(block_size(class_of(1051).unwrap()), 1056);
        assert_eq!(block_size(class_of(156).unwrap()), 160);
        assert_eq!(block_size(class_of(128).unwrap()), 128);
        assert_eq!(block_size(class_of(513).unwrap()), 544);
        assert_eq!(block_size(class_of(2048).unwrap()), 2048);
        assert_eq!(block_size(class_of(4096).unwrap()), 4096);
        assert_eq!(MAX_BLOCK, 26208);
        assert!(class_of(MAX_BLOCK + 1).is_none());
        for size in 1..=MAX_BLOCK {
            let b = block_size(class_of(size).unwrap());
            assert!(b >= size && b % 16 == 0, "{size} -> {b}");
        }
    }
}
