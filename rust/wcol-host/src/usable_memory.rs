//! The memory this process may use, from which its host sets a query's budget.

#![expect(unsafe_code, reason = "OS calls for the memory a process may use")]

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

/// The machine's physical memory in bytes, or the least its cgroups hold it to where that is
/// less. `None` where the system does not say.
pub fn usable_memory() -> Option<u64> {
    let physical = physical_memory()?;
    Some(limiting_cgroup().map_or(physical, |(limit, _)| limit.min(physical)))
}

/// The budget of each of `share` processes that run at once within `limit`: for one alone,
/// three quarters of `limit`, or all but 1 GiB of it where that is more (past 4 GiB). The rest is
/// for what the budget does not count (stacks, the allocator's free pages and huge pages, the
/// footer), the page cache that holds the file, and the OS: under cgroup limits that came to at
/// most about 125 MiB up to 4 GiB, and huge pages added 100–200 MiB past it, so a fixed 1 GiB
/// covers a large machine without leaving a quarter of it idle. Each process past the first adds
/// what its own budget does not count, 128 MiB.
pub fn budget_of(limit: u64, share: NonZeroUsize) -> u64 {
    let share = share.get() as u64;
    let limit = limit.saturating_sub((share - 1) * (128 << 20));
    (limit / 4 * 3).max(limit.saturating_sub(1 << 30)) / share
}

/// The bytes of memory this process holds that are not a file's, those its allocator keeps after
/// they were freed among them: `None` outside Linux.
#[cfg(target_os = "linux")]
pub fn held_memory() -> Option<u64> {
    // In pages: the whole address space, what of it is in memory, and what of that is of files.
    let pages = std::fs::read_to_string("/proc/self/statm").ok()?;
    let mut pages = pages.split(' ').skip(1).map(str::parse::<u64>);
    let (resident, files) = (pages.next()?.ok()?, pages.next()?.ok()?);
    // SAFETY: `sysconf` only reads the system's configuration.
    let page = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    Some(resident.saturating_sub(files) * page)
}

#[cfg(not(target_os = "linux"))]
pub fn held_memory() -> Option<u64> {
    None
}

/// The machine's physical memory in bytes, or `None` where the system does not say.
#[cfg(unix)]
fn physical_memory() -> Option<u64> {
    // SAFETY: `sysconf` only reads the system's configuration.
    let (pages, page) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let bytes = u64::try_from(pages)
        .ok()?
        .checked_mul(u64::try_from(page).ok()?)?;
    (bytes > 0).then_some(bytes)
}

#[cfg(windows)]
fn physical_memory() -> Option<u64> {
    /// `MEMORYSTATUSEX`: its size, the percentage in use, then seven sizes in bytes, physical
    /// memory's first.
    #[repr(C)]
    struct MemoryStatus {
        size: u32,
        load: u32,
        bytes: [u64; 7],
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GlobalMemoryStatusEx(status: *mut MemoryStatus) -> i32;
    }
    let mut status = MemoryStatus {
        size: std::mem::size_of::<MemoryStatus>() as u32,
        load: 0,
        bytes: [0; 7],
    };
    // SAFETY: the call only fills the struct, whose layout and size are what it expects.
    let filled = unsafe { GlobalMemoryStatusEx(&mut status) } != 0;
    filled.then_some(status.bytes[0])
}

/// The cgroup v2 whose `memory.max` holds this process to the least, with that limit: `None` on
/// cgroup v1, outside Linux, or where every one it can see is `max`. A container may see no
/// cgroup above its own.
pub(crate) fn limiting_cgroup() -> Option<(u64, PathBuf)> {
    let root = Path::new("/sys/fs/cgroup");
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroups.lines().find_map(|line| line.strip_prefix("0::/"))?;
    let (limit, cgroup) = least_limit(Path::new(path), |cgroup| {
        std::fs::read_to_string(root.join(cgroup).join("memory.max")).ok()
    })?;
    Some((limit, root.join(cgroup)))
}

/// The least limit of the cgroup at `path` and of those it lies in, which hold it too, and whose
/// it is, as `max_of` reads each one's `memory.max`. One that reads `max`, or has none, sets no
/// limit.
fn least_limit(path: &Path, max_of: impl Fn(&Path) -> Option<String>) -> Option<(u64, &Path)> {
    path.ancestors()
        .filter_map(|cgroup| Some((max_of(cgroup)?.trim().parse().ok()?, cgroup)))
        .min()
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::path::Path;

    use super::{budget_of, least_limit};

    const GIB: u64 = 1 << 30;

    fn shared(limit: u64, share: usize) -> u64 {
        budget_of(limit, NonZeroUsize::new(share).expect("a process"))
    }

    #[test]
    fn budget_is_three_quarters_up_to_4_gib_then_all_but_1_gib() {
        assert_eq!(shared(GIB, 1), 3 * GIB / 4);
        assert_eq!(shared(2 * GIB, 1), 3 * GIB / 2);
        assert_eq!(shared(4 * GIB, 1), 3 * GIB);
        assert_eq!(shared(8 * GIB, 1), 7 * GIB);
        assert_eq!(shared(32 * GIB, 1), 31 * GIB);
        assert_eq!(shared(0, 1), 0);
    }

    #[test]
    fn processes_that_run_at_once_split_what_128_mib_for_each_past_the_first_leaves() {
        assert_eq!(shared(32 * GIB, 4), (31 * GIB - 3 * GIB / 8) / 4);
        assert_eq!(shared(2 * GIB, 4), (2 * GIB - 3 * GIB / 8) / 4 * 3 / 4);
        assert_eq!(shared(GIB / 4, 4), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn what_is_written_to_is_held() {
        const BYTES: usize = 256 << 20;
        let before = super::held_memory().expect("Linux says");
        let written = std::hint::black_box(vec![1_u8; BYTES]);
        let held = super::held_memory().expect("Linux says");
        // Other tests of this process allocate and free meanwhile.
        assert!(held > before + BYTES as u64 / 2, "{before}, then {held}");
        drop(written);
    }

    /// A cgroup without a limit is held to those above it, and one with its own to the least.
    #[test]
    fn a_cgroup_is_held_to_every_limit_above_it() {
        let max_of = |cgroup: &Path| {
            let max = match cgroup.to_str()? {
                "job" => "1000\n",
                "job/wide" => "2000\n",
                "job/narrow" => "500\n",
                "job/open" => "max\n",
                _ => return None,
            };
            Some(max.to_string())
        };
        let limit = |path| least_limit(Path::new(path), max_of);
        let job = Some((1000, Path::new("job")));
        assert_eq!(limit("job/open"), job);
        assert_eq!(limit("job/open/no-controller"), job);
        assert_eq!(limit("job/wide"), job);
        assert_eq!(limit("job/narrow"), Some((500, Path::new("job/narrow"))));
        assert_eq!(limit("other"), None);
        assert_eq!(limit(""), None);
    }
}
