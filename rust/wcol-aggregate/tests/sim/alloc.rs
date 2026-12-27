//! An allocator that counts a thread's bytes, and refuses them past a limit.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    /// The most `LIVE` has been since [`reset_peak`].
    static PEAK: Cell<isize> = const { Cell::new(0) };
    /// Refuse an allocation that would take `LIVE` past this.
    pub(crate) static LIMIT: Cell<isize> = const { Cell::new(isize::MAX) };
}

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`, or fails as an allocator may"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let size = layout.size() as isize;
        if LIVE.try_with(|n| n.get() + size > LIMIT.with(Cell::get)) == Ok(true) {
            return std::ptr::null_mut();
        }
        let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
        let _ = LIVE.try_with(|n| {
            n.set(n.get() + size);
            PEAK.with(|p| p.set(p.get().max(n.get())));
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = LIVE.try_with(|n| n.set(n.get() - layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

pub(crate) fn allocs() -> u64 {
    ALLOCS.with(Cell::get)
}

pub(crate) fn live_bytes() -> isize {
    LIVE.with(Cell::get)
}

pub(crate) fn reset_peak() {
    PEAK.with(|p| p.set(live_bytes()));
}

pub(crate) fn peak_bytes() -> isize {
    PEAK.with(Cell::get)
}
