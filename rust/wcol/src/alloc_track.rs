//! The allocator probe for native runs. Live bytes are what Rust still holds; peak is the
//! highest live total since the process started, or since [`reset_peak`]; allocations count
//! every allocation and reallocation since the process started. All read zero unless the
//! `alloc-track-native` feature installs the counting allocator.

#[cfg(not(feature = "alloc-track-native"))]
mod tracking {
    pub fn live() -> usize {
        0
    }

    pub fn peak() -> usize {
        0
    }

    pub fn allocations() -> u64 {
        0
    }

    pub fn reset_peak() {}
}

#[cfg(feature = "alloc-track-native")]
mod tracking {
    use std::alloc::{GlobalAlloc, Layout};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);
    static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

    pub fn live() -> usize {
        LIVE.load(Ordering::Relaxed)
    }

    pub fn peak() -> usize {
        PEAK.load(Ordering::Relaxed)
    }

    pub fn allocations() -> u64 {
        ALLOCATIONS.load(Ordering::Relaxed)
    }

    pub fn reset_peak() {
        PEAK.store(live(), Ordering::Relaxed);
    }

    fn add(size: usize) {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        let now = LIVE.fetch_add(size, Ordering::Relaxed) + size;
        let mut seen = PEAK.load(Ordering::Relaxed);
        while now > seen {
            match PEAK.compare_exchange_weak(seen, now, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(current) => seen = current,
            }
        }
    }

    /// One atomic step, as `add`: threads free at once under the threaded executor, and a
    /// load then a store would lose one of two frees.
    fn sub(size: usize) {
        LIVE.fetch_sub(size, Ordering::Relaxed);
    }

    struct Track;

    unsafe impl GlobalAlloc for Track {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = std::alloc::System.alloc(layout);
            if !ptr.is_null() {
                add(layout.size());
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            std::alloc::System.dealloc(ptr, layout);
            sub(layout.size());
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = std::alloc::System.alloc_zeroed(layout);
            if !ptr.is_null() {
                add(layout.size());
            }
            ptr
        }

        // Forwarded so a growing buffer can grow in place, as on Wasm: the default copies,
        // which slows what a benchmark times and counts old and new together at the peak.
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let grown = std::alloc::System.realloc(ptr, layout, new_size);
            if !grown.is_null() {
                sub(layout.size());
                add(new_size);
            }
            grown
        }
    }

    #[global_allocator]
    static ALLOC: Track = Track;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemorySnapshot {
    pub live_bytes: usize,
    pub peak_bytes: usize,
    pub allocations: u64,
}

/// Start a new peak at what is live now.
pub fn reset_peak() {
    tracking::reset_peak();
}

pub fn snapshot() -> MemorySnapshot {
    MemorySnapshot {
        live_bytes: tracking::live(),
        peak_bytes: tracking::peak(),
        allocations: tracking::allocations(),
    }
}
