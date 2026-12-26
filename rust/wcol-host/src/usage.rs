//! What the OS counts this process as having used, as `getrusage` reports it: the native
//! binaries time their runs by it, and each worker reports it with its part of a graph.

#![expect(unsafe_code, reason = "the OS's count of the process's use")]

use std::time::Duration;

/// This process's use so far.
#[derive(Clone, Copy, Debug)]
pub struct Usage {
    /// CPU time, every thread's, in user and system mode.
    pub cpu: Duration,
    /// The most it was resident at once, in bytes.
    pub resident_peak: u64,
}

pub fn usage() -> Usage {
    // SAFETY: `getrusage` only writes the struct it is given, and zeroes are a valid `rusage`.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec.max(0) as u64) + Duration::from_micros(t.tv_usec.max(0) as u64)
    };
    // macOS counts the peak in bytes, Linux in KiB.
    let unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
    Usage {
        cpu: time(usage.ru_utime) + time(usage.ru_stime),
        resident_peak: (usage.ru_maxrss.max(0) as u64).saturating_mul(unit),
    }
}
