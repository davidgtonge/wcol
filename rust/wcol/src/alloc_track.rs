//! The allocator probe for native runs. Live bytes are what Rust still holds; peak is the
//! highest live total since the process started, or since [`reset_peak`]; allocations count
//! every allocation and reallocation since the process started; [`thread_bytes`] is what the
//! calling thread has allocated less what it has freed, so a thread can measure its own work
//! while others allocate, and [`thread_peak`] the most it reached since [`thread_mark`]. All
//! read zero unless the `alloc-track-native` feature installs the counting allocator, and stop
//! where they stood once counting stops.
//!
//! Counting costs: with every thread updating the same three counters, an allocation and free
//! takes about 1.1 µs on each of ten threads at once, against 22 to 39 ns uncounted
//! (`docs/native-host.md` stage 4). So a benchmark counts one run, then calls [`stop_counting`]
//! and times the others: from then on each allocation goes to mimalloc, after one read of a
//! flag no thread writes again.
//!
//! mimalloc is the native binaries' allocator: `native_run` and `native_procs` declare it, and
//! the counting allocator wraps it, so the bench and the speed gate measure what they run.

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

    pub fn thread_bytes() -> isize {
        0
    }

    pub fn thread_mark() -> isize {
        0
    }

    pub fn thread_peak() -> isize {
        0
    }

    pub fn counting() -> bool {
        false
    }

    pub fn reset_peak() {}

    pub fn stop_counting() {}
}

#[cfg(feature = "alloc-track-native")]
mod tracking {
    use std::alloc::{GlobalAlloc, Layout};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    use mimalloc::MiMalloc;

    /// Counting from the process's start, until [`stop_counting`]: never again after, since
    /// the frees of what it did not count would make live bytes wrong.
    static COUNTING: AtomicBool = AtomicBool::new(true);
    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);
    static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

    thread_local! {
        // Constant, with nothing to drop: reading them never allocates, so the allocator may.
        static THREAD: Cell<isize> = const { Cell::new(0) };
        /// The most `THREAD` reached since `thread_mark`.
        static THREAD_PEAK: Cell<isize> = const { Cell::new(0) };
    }

    pub fn live() -> usize {
        LIVE.load(Ordering::Relaxed)
    }

    pub fn peak() -> usize {
        PEAK.load(Ordering::Relaxed)
    }

    pub fn allocations() -> u64 {
        ALLOCATIONS.load(Ordering::Relaxed)
    }

    pub fn thread_bytes() -> isize {
        THREAD.with(Cell::get)
    }

    pub fn thread_mark() -> isize {
        let now = thread_bytes();
        THREAD_PEAK.with(|peak| peak.set(now));
        now
    }

    pub fn thread_peak() -> isize {
        THREAD_PEAK.with(Cell::get)
    }

    pub fn reset_peak() {
        PEAK.store(live(), Ordering::Relaxed);
    }

    pub fn stop_counting() {
        COUNTING.store(false, Ordering::Relaxed);
    }

    pub fn counting() -> bool {
        COUNTING.load(Ordering::Relaxed)
    }

    fn on_thread(size: isize) {
        // `try_with` cannot fail for a constant with nothing to drop, and an allocator must not
        // panic.
        let _ = THREAD.try_with(|bytes| {
            let now = bytes.get().wrapping_add(size);
            bytes.set(now);
            let _ = THREAD_PEAK.try_with(|peak| peak.set(peak.get().max(now)));
        });
    }

    fn add(size: usize) {
        on_thread(size as isize);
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
        on_thread(-(size as isize));
        LIVE.fetch_sub(size, Ordering::Relaxed);
    }

    struct Track;

    unsafe impl GlobalAlloc for Track {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = MiMalloc.alloc(layout);
            if !ptr.is_null() && counting() {
                add(layout.size());
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            MiMalloc.dealloc(ptr, layout);
            if counting() {
                sub(layout.size());
            }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = MiMalloc.alloc_zeroed(layout);
            if !ptr.is_null() && counting() {
                add(layout.size());
            }
            ptr
        }

        // Forwarded so a growing buffer can grow in place, as on Wasm: the default copies,
        // which slows what a benchmark times and counts old and new together at the peak.
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let grown = MiMalloc.realloc(ptr, layout, new_size);
            if !grown.is_null() && counting() {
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

/// What the calling thread has allocated less what it has freed, since it started.
pub fn thread_bytes() -> isize {
    tracking::thread_bytes()
}

/// Start the calling thread's peak at what it holds now ([`thread_bytes`]), and return that.
pub fn thread_mark() -> isize {
    tracking::thread_mark()
}

/// The most the calling thread held since its last [`thread_mark`].
pub fn thread_peak() -> isize {
    tracking::thread_peak()
}

/// Whether allocations are counted: from the process's start until [`stop_counting`], and only
/// with the counting allocator.
pub fn counting() -> bool {
    tracking::counting()
}

/// Count nothing more, for the rest of the process: every count then reads as it stood.
pub fn stop_counting() {
    tracking::stop_counting();
}

pub fn snapshot() -> MemorySnapshot {
    MemorySnapshot {
        live_bytes: tracking::live(),
        peak_bytes: tracking::peak(),
        allocations: tracking::allocations(),
    }
}

/// Keep what the OS charges the process to what its heap holds, so that a budget bounds it
/// (`docs/native-host.md` section 6). Called first in each native binary's `main`, before it
/// starts a thread: mimalloc's options are not thread safe. Two of mimalloc's defaults keep
/// memory resident that no reservation counts:
/// - **It returns freed memory to the OS a second later** (`purge_delay`, 1,000 ms in
///   mimalloc 3). A table's old buffer, freed as it doubles, or a task's, freed as it ends, goes
///   back to the pool at once and may be granted again while its pages are still resident.
///   This purges at once.
/// - **On Linux, transparent huge pages back its arenas:** under `always`, or `madvise`, which
///   mimalloc asks for, a span touched anywhere in a 2 MiB page faults in all of it, and a purge
///   inside one frees nothing until the kernel splits it. This turns them off for the process.
///
/// On the 2M sample at a 192 MiB budget and four workers, Q4's peak anonymous memory fell from
/// 120 to 37 MiB and Q33's from 264 to 153, against engine peaks of 39 and 177 MiB.
#[cfg(feature = "native")]
pub fn keep_resident_to_heap() {
    // SAFETY: setting an option only stores its value.
    unsafe { libmimalloc_sys::mi_option_set(PURGE_DELAY, 0) };
    // SAFETY: `PR_SET_THP_DISABLE` only sets a flag of this process's memory.
    #[cfg(target_os = "linux")]
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0)
    };
}

/// `mi_option_purge_delay` in `mimalloc.h`, which `libmimalloc-sys` names no constant for.
#[cfg(feature = "native")]
const PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::{keep_resident_to_heap, PURGE_DELAY};

    /// The option it sets is mimalloc's purge delay: a second by default in mimalloc 3, so a
    /// mimalloc whose options are numbered otherwise fails here, not silently.
    #[test]
    fn it_purges_freed_memory_at_once() {
        // SAFETY: reading an option only loads its value.
        let delay = || unsafe { libmimalloc_sys::mi_option_get(PURGE_DELAY) };
        assert_eq!(delay(), 1_000);
        keep_resident_to_heap();
        assert_eq!(delay(), 0);
    }
}
