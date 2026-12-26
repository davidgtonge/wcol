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
//! mimalloc is the native binaries' allocator: `wcol` declares it, and
//! the counting allocator wraps it, so the bench and the speed gate measure what they run.

#![allow(unsafe_code, reason = "a global allocator")]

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

    #[allow(
        clippy::undocumented_unsafe_blocks,
        reason = "each call hands the caller's own arguments to `MiMalloc`; the counters only observe it"
    )]
    unsafe impl GlobalAlloc for Track {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { MiMalloc.alloc(layout) };
            if !ptr.is_null() && counting() {
                add(layout.size());
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { MiMalloc.dealloc(ptr, layout) };
            if counting() {
                sub(layout.size());
            }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { MiMalloc.alloc_zeroed(layout) };
            if !ptr.is_null() && counting() {
                add(layout.size());
            }
            ptr
        }

        // Forwarded so a growing buffer can grow in place, as on Wasm: the default copies,
        // which slows what a benchmark times and counts old and new together at the peak.
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let grown = unsafe { MiMalloc.realloc(ptr, layout, new_size) };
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

/// Give up transparent huge pages where they cost more than they give: under a small budget,
/// and on a machine that cannot supply them. Called once a binary has read its arguments,
/// before it starts a thread; processes it starts keep the setting.
///
/// On Linux mimalloc's arenas take huge pages (under THP `always`, or `madvise`, which it asks
/// for): a span touched anywhere in a 2 MiB page faults in all of it, and memory freed inside
/// one stays resident until the kernel splits it. No reservation counts those bytes
/// (`docs/native-host.md` section 6). On full hits with four workers they were 100 to 200 MiB
/// past the live heap, and under a cgroup's 256 MiB limit at a 192 MiB budget the cgroup
/// stopped fifteen queries. Without huge pages a query's anonymous memory stays within 25 MiB
/// of what the host reserved. They are worth 3 to 8% on the hash-heavy queries, though, so
/// with no budget or one of [`HUGE_PAGES_FROM`] or more, of which those bytes are a twentieth
/// at most, the process keeps them, unless its faults would stall for them
/// (`compaction_fails`).
#[cfg(feature = "native")]
pub fn fit_pages(budget: Option<u64>) {
    #[cfg(target_os = "linux")]
    if budget.is_some_and(|budget| budget < HUGE_PAGES_FROM) || huge_pages_stall() {
        // SAFETY: `PR_SET_THP_DISABLE` only sets a flag on this process's memory.
        unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = budget; // Only Linux has transparent huge pages.
}

/// Whether the kernel's counts say this machine cannot make huge pages. A machine that does
/// not publish them keeps its huge pages.
#[cfg(all(feature = "native", target_os = "linux"))]
fn huge_pages_stall() -> bool {
    std::fs::read_to_string("/proc/vmstat").is_ok_and(|counts| compaction_fails(&counts))
}

/// Whether, by `/proc/vmstat`'s counts since boot, nearly every fault that stopped to make a
/// huge page failed: more than [`FAILS_A_SUCCESS`] failures a success, and more than a
/// thousand in all.
///
/// A fault in memory that asked for huge pages takes a free one, and with none free stops to
/// make one, moving other pages aside (compaction). On a fresh machine that is quick and
/// succeeds. Where memory is fragmented it fails, each try costing milliseconds, and the fault
/// gets a small page after all. The bench box, 55 days up, had failed 7.58 million of 7.79
/// million tries: Q18 on twelve threads spent 43 s of CPU in the kernel against 24 s in the
/// engine for 0.5 GiB of huge pages in 6.3, and 7 s without them.
#[cfg(all(feature = "native", any(test, target_os = "linux")))]
fn compaction_fails(vmstat: &str) -> bool {
    let count = |name: &str| {
        let value = |line: &str| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok();
        vmstat.lines().find_map(value).unwrap_or(0_u64)
    };
    count("compact_fail") > FAILS_A_SUCCESS * count("compact_success").max(128)
}

/// Have mimalloc give the OS back pages as they are freed, under a small budget, for an export.
/// Called where [`fit_pages`] is.
///
/// mimalloc keeps freed pages a second for its next allocations. An export frees batches and
/// pages all the time, so however small its budget it holds 50 to 130 MB of them: converting 105
/// columns of CSV at a 72 MB budget took 145 MB on six threads, and 43 with pages given back at
/// once. That takes 10 to 30% longer, so a budget of [`KEEP_FREED_FROM`] or more, which covers
/// them, keeps them.
#[cfg(feature = "native")]
pub fn free_at_once(budget: u64) {
    if budget < KEEP_FREED_FROM {
        // SAFETY: any thread may set an option, and mimalloc reads this one as it frees.
        unsafe { libmimalloc_sys::mi_option_set(PURGE_DELAY, 0) };
    }
}

/// Give the OS back what the process has freed, now. mimalloc keeps freed pages a second for its
/// next allocations, which is faster, but a scan that opens on the memory another just freed is
/// then charged beside it: Q23 at a 104 MB budget reached 183 MB. For a host out of memory, not
/// for every task: giving pages back at once made short queries 1.6 to 1.8 times as long.
pub fn give_back_freed() {
    #[cfg(feature = "native")]
    // SAFETY: `mi_collect` frees only what no one holds, and any thread may call it.
    unsafe {
        libmimalloc_sys::mi_collect(true)
    };
}

/// Give the calling thread its mimalloc heap, which its first allocation would otherwise make.
/// Until then the heap is null on macOS and Windows, and mimalloc 3.3.2 crashes reading it if the
/// thread's first call is a realloc that fits the block it has, as when a worker takes over a
/// task another worker opened. mimalloc 3.4.0 fixed it (microsoft/mimalloc#1304), so this can go
/// once `libmimalloc-sys` carries that or later.
pub fn init_thread() {
    #[cfg(feature = "native")]
    // SAFETY: any thread may call `mi_thread_init`, which does nothing where the heap is made.
    unsafe {
        libmimalloc_sys::mi_thread_init()
    };
}

/// The smallest budget at which the native binaries keep huge pages.
#[cfg(feature = "native")]
pub const HUGE_PAGES_FROM: u64 = 4 << 30;

/// Failed tries at making a huge page for each one that succeeded, past which a machine is
/// taken not to supply them.
#[cfg(all(feature = "native", any(test, target_os = "linux")))]
const FAILS_A_SUCCESS: u64 = 8;

/// The smallest budget at which an export lets mimalloc keep freed pages.
#[cfg(feature = "native")]
const KEEP_FREED_FROM: u64 = 256 << 20;

/// mimalloc's `mi_option_purge_delay`, which `libmimalloc-sys` does not name.
#[cfg(feature = "native")]
const PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

#[cfg(all(test, feature = "native"))]
mod tests {
    #[test]
    fn the_purge_delay_is_the_option_that_starts_at_a_second() {
        // SAFETY: any thread may read an option.
        let delay = unsafe { libmimalloc_sys::mi_option_get(super::PURGE_DELAY) };
        assert_eq!(delay, 1000);
    }

    #[test]
    fn huge_pages_go_only_where_nearly_every_try_at_making_one_failed() {
        let counts = |fail: u64, success: u64| {
            let stall = fail + success;
            format!("compact_stall {stall}\ncompact_fail {fail}\ncompact_success {success}\n")
        };
        // The bench box, 55 days up.
        assert!(super::compaction_fails(&counts(7_579_360, 212_827)));
        // A fresh machine has tried nothing, and a healthy one makes most of what it tries.
        assert!(!super::compaction_fails(&counts(0, 0)));
        assert!(!super::compaction_fails(&counts(2_000, 1_000)));
        assert!(!super::compaction_fails(&counts(8_000, 1_000)));
        // A thousand failures are too few to judge a machine by.
        assert!(!super::compaction_fails(&counts(1_024, 0)));
        assert!(super::compaction_fails(&counts(1_025, 0)));
        // A kernel built without compaction counts nothing.
        assert!(!super::compaction_fails("compact_failures 9000\n"));
    }
}
