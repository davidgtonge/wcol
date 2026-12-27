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

#![cfg_attr(
    any(feature = "native", feature = "alloc-track-native"),
    expect(unsafe_code, reason = "a global allocator")
)]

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

    pub fn clear_zeroed() {}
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
    /// From [`clear_zeroed`] on.
    static CLEARING: AtomicBool = AtomicBool::new(false);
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

    pub fn clear_zeroed() {
        CLEARING.store(true, Ordering::Relaxed);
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

    #[expect(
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
            let clearing = CLEARING.load(Ordering::Relaxed);
            let ptr = if clearing {
                unsafe { MiMalloc.alloc(layout) }
            } else {
                unsafe { MiMalloc.alloc_zeroed(layout) }
            };
            if !ptr.is_null() {
                if clearing {
                    unsafe { ptr.write_bytes(0, layout.size()) };
                }
                if counting() {
                    add(layout.size());
                }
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
pub(crate) fn thread_bytes() -> isize {
    tracking::thread_bytes()
}

/// Start the calling thread's peak at what it holds now ([`thread_bytes`]), and return that.
pub(crate) fn thread_mark() -> isize {
    tracking::thread_mark()
}

/// The most the calling thread held since its last [`thread_mark`].
pub(crate) fn thread_peak() -> isize {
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

/// Clear every zeroed allocation from here on, for a process whose instructions are counted.
///
/// mimalloc clears one only if its memory was used before: fresh memory is zero already. Which
/// it hands out hangs on where every earlier allocation lies, down to the smallest, so what a
/// query's zeroed buffers cost would change with a line of a report.
pub fn clear_zeroed() {
    tracking::clear_zeroed();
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
/// (`scans_in_vain`).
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

/// Whether the kernel's counts say that stopping to make huge pages is wasted on this machine.
/// A machine that does not publish them keeps its huge pages.
#[cfg(all(feature = "native", target_os = "linux"))]
fn huge_pages_stall() -> bool {
    std::fs::read_to_string("/proc/vmstat").is_ok_and(|counts| scans_in_vain(&counts))
}

/// Whether, by `/proc/vmstat`'s counts since boot, this machine's faults have scanned more than
/// [`SCANNED_A_HUGE_PAGE`] pages for each huge page they made, counting 128 made at least, so
/// that a machine's first tries do not decide.
///
/// A fault in memory that asked for huge pages takes a free one, and with none free stops to
/// make one: the kernel scans for pages to move aside (compaction). How often that fails says
/// little. On a fresh machine full of file cache eight to twenty-five tries fail for each that
/// succeeds, each after a few hundred pages, and the fault gets its huge page all the same
/// once the kernel has dropped cache: CI's runners scanned 10 thousand pages a huge page made
/// at most, and without huge pages their largest group-bys were 15 to 40% slower. Where memory
/// is fragmented a try scans tens of thousands of pages and still fails. The bench box, 56
/// days up, had scanned 1.27 million a huge page made: Q18 on twelve threads spent 43 s of CPU
/// in the kernel against 24 s in the engine, and 7 s without huge pages.
#[cfg(all(feature = "native", any(test, target_os = "linux")))]
fn scans_in_vain(vmstat: &str) -> bool {
    let count = |name: &str| {
        let value = |line: &str| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok();
        vmstat.lines().find_map(value).unwrap_or(0_u64)
    };
    let scanned = count("compact_migrate_scanned") + count("compact_free_scanned");
    // The totals count the kernel's background compaction too, which no fault waits for.
    let in_background =
        count("compact_daemon_migrate_scanned") + count("compact_daemon_free_scanned");
    let made = count("compact_success").max(128);
    scanned.saturating_sub(in_background) > SCANNED_A_HUGE_PAGE * made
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
#[cfg(all(feature = "native", target_os = "linux"))]
const HUGE_PAGES_FROM: u64 = 4 << 30;

/// Pages a machine's faults may scan for each huge page they make, past which it is taken to
/// stop for nothing: 512 MiB of small pages for 2 MiB. CI's runners and the bench box are each
/// about ten times to one side of it.
#[cfg(all(feature = "native", any(test, target_os = "linux")))]
const SCANNED_A_HUGE_PAGE: u64 = 1 << 17;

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

    /// Nothing else says so if a build does not read `.cargo/config.toml`.
    #[test]
    fn the_build_set_what_mimalloc_does_with_huge_pages() {
        // SAFETY: any thread may read an option.
        let allow = unsafe { libmimalloc_sys::mi_option_get(libmimalloc_sys::mi_option_allow_thp) };
        assert_eq!(allow, 1);
    }

    #[test]
    fn huge_pages_go_only_where_faults_scan_far_more_than_they_make() {
        // Pages scanned in all and in the background, each as (migrate, free), and huge pages
        // made.
        let counts = |scanned: (u64, u64), background: (u64, u64), made: u64| {
            format!(
                "compact_migrate_scanned {}\ncompact_free_scanned {}\ncompact_fail 9000\n\
                 compact_success {made}\ncompact_daemon_migrate_scanned {}\n\
                 compact_daemon_free_scanned {}\n",
                scanned.0, scanned.1, background.0, background.1
            )
        };
        let stalls =
            |scanned, background, made| super::scans_in_vain(&counts(scanned, background, made));
        // The bench box, 56 days up: 1.27 million pages scanned in faults a huge page made.
        let bench_box = (622_790_366_281, 753_157_085_826);
        assert!(stalls(
            bench_box,
            (479_033_826_607, 615_025_631_893),
            221_905
        ));
        // A CI runner after a full bench, at 9 thousand, and early in one, when 1,164 tries
        // had failed for 141 huge pages made.
        assert!(!stalls(
            (21_454_664, 43_282_802),
            (10_944_609, 21_253_457),
            3_554
        ));
        assert!(!stalls((1_321_612, 2_867_375), (1_207_328, 2_763_517), 141));
        // A fresh machine has scanned nothing, and no fault waits for a background scan.
        assert!(!stalls((0, 0), (0, 0), 0));
        assert!(!stalls((1 << 40, 1 << 40), (1 << 40, 1 << 40), 0));
        // A machine's first scans are too few to judge it by.
        assert!(!stalls((128 << 17, 0), (0, 0), 0));
        assert!(stalls((128 << 17, 1), (0, 0), 0));
        // A kernel built without compaction counts nothing.
        assert!(!super::scans_in_vain("nr_free_pages 9000\n"));
    }
}
