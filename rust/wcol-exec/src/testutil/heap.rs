//! The system allocator, counting each thread's bytes, so tests that run side by side each count
//! their own.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

/// A thread that is ending has no counts left, and none is wanted.
fn grew(bytes: isize) {
    let live = LIVE.try_with(|live| {
        live.set(live.get() + bytes);
        live.get()
    });
    if let Ok(live) = live {
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live)));
    }
}

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        grew(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The heap a call took on its thread.
pub(crate) struct Heap {
    /// What it left allocated.
    pub(crate) live: usize,
    /// The most it held at once.
    pub(crate) peak: usize,
}

/// What `f`, which frees nothing of its caller's, returns, and the heap it took.
pub(crate) fn heap_of<T>(f: impl FnOnce() -> T) -> (T, Heap) {
    let before = LIVE.get();
    PEAK.set(before);
    let out = f();
    let since = |now: isize| usize::try_from(now - before).unwrap_or(0);
    let heap = Heap {
        live: since(LIVE.get()),
        peak: since(PEAK.get()),
    };
    (out, heap)
}
