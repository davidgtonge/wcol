//! What a package that has WCOL inside it needs, whatever its language: the Node.js add-on
//! (`wcol-nodejs`) and the Python extension module (`wcol-python`). They take the same tables,
//! options and defaults, and tell failures apart by the same codes.

use std::path::PathBuf;
use std::thread::available_parallelism;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::source_type;

use crate::native_job::default_scans;
use crate::query::{Limits, Table};
use crate::run_native::Threads;
use crate::usable_memory::usable_memory;

/// What a package's error calls `class`.
pub fn code(class: ErrorClass) -> &'static str {
    match class {
        ErrorClass::Refused => "WCOL_REFUSED",
        ErrorClass::BadInput => "WCOL_BAD_INPUT",
        ErrorClass::Retryable => "WCOL_RETRYABLE",
        ErrorClass::Bug => "WCOL_BUG",
    }
}

/// Table `name` of `files`, whose integer columns hold what `types` names ([`source_type`]).
pub fn table<'a>(
    name: &str,
    files: Vec<PathBuf>,
    types: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> WcolResult<Table> {
    let typed = |(column, ty): (&String, &String)| {
        let unknown = || {
            let why = format!("{name}.types.{column} must be DATE or TIMESTAMP_S");
            WcolError::new(ErrorClass::BadInput, why)
        };
        Ok((column.clone(), source_type(ty).ok_or_else(unknown)?))
    };
    Ok(Table {
        name: name.into(),
        files,
        types: types.into_iter().map(typed).collect::<WcolResult<_>>()?,
        uncut: false,
    })
}

/// How a query runs: on `threads`, or one for each core, and within `memory` bytes, or one of so
/// many `parts` of what the process may use, which it shares with a program and other queries.
pub fn limits(
    threads: Option<usize>,
    memory: Option<u64>,
    parts: u64,
) -> WcolResult<(Threads, Limits)> {
    let cores = || available_parallelism().map_or(1, usize::from);
    let threads = Threads::new(threads.unwrap_or_else(cores));
    let unknown = || {
        let why = "cannot read the machine's memory: give `memory`";
        WcolError::new(ErrorClass::BadInput, why)
    };
    let memory = match memory {
        Some(bytes) => bytes,
        None => usable_memory().ok_or_else(unknown)? / parts,
    };
    let scans = default_scans(threads.workers);
    Ok((threads, Limits { scans, memory }))
}

/// Whether the CPU and the OS run x86-64-v3, which the packages are built for: a package asks
/// before anything else of its own runs. `is_x86_feature_detected` would say yes unasked: the
/// build assumes the features it asks about.
#[cfg(target_arch = "x86_64")]
pub fn cpu_runs_this() -> bool {
    use std::arch::x86_64::__cpuid_count;
    let has = |register: u32, bits: &[u32]| bits.iter().all(|bit| register >> bit & 1 == 1);
    // SAFETY: every x86-64 CPU has `cpuid`, and `xgetbv` where bit 27 says the OS uses it.
    unsafe {
        let (basic, extended) = (__cpuid_count(0, 0).eax, __cpuid_count(1 << 31, 0).eax);
        // FMA, MOVBE, OSXSAVE, AVX, F16C; then BMI1, AVX2, BMI2; then LZCNT.
        let listed = basic >= 7
            && extended > 1 << 31
            && has(__cpuid_count(1, 0).ecx, &[12, 22, 27, 28, 29])
            && has(__cpuid_count(7, 0).ebx, &[3, 5, 8])
            && has(__cpuid_count((1 << 31) + 1, 0).ecx, &[5]);
        // The OS saves the registers AVX uses.
        listed && {
            let saved: u32;
            std::arch::asm!("xgetbv", in("ecx") 0, out("eax") saved, out("edx") _);
            has(saved, &[1, 2])
        }
    }
}

/// Every CPU of the other architectures runs what the packages are built for.
#[cfg(not(target_arch = "x86_64"))]
pub fn cpu_runs_this() -> bool {
    true
}
