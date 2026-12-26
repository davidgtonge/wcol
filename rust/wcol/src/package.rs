//! What a package that has WCOL inside it needs, whatever its language: the Node.js add-on
//! (`wcol-nodejs`) and the Python extension module (`wcol-python`). They take the same tables,
//! options and defaults, and tell failures apart by the same codes.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::available_parallelism;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

use crate::native_job::default_scans;
use crate::query::{Limits, Query, Table, Tables};
use wcol_host::run_native::Threads;
use wcol_host::usable_memory::usable_memory;

/// What a package's error calls `class`.
pub fn code(class: ErrorClass) -> &'static str {
    match class {
        ErrorClass::Refused => "WCOL_REFUSED",
        ErrorClass::BadInput => "WCOL_BAD_INPUT",
        ErrorClass::Retryable => "WCOL_RETRYABLE",
        ErrorClass::Bug => "WCOL_BUG",
    }
}

/// What a package's error calls a query asked of a connection that was closed. No query failed, so
/// it is no [`ErrorClass`]: the package itself says it.
pub const CLOSED: &str = "WCOL_CLOSED";

/// What a package says of a query that panicked, in place of the query's own error.
pub const PANICKED: &str = "a panic, whose message is on stderr";

/// A query's threads: `asked` of them, or one for each core.
pub fn threads(asked: Option<usize>) -> Threads {
    let cores = || available_parallelism().map_or(1, usize::from);
    Threads::new(asked.unwrap_or_else(cores))
}

/// One of `parts` parts of the memory that the process may use: a query's, if it is not told, as
/// it shares that with a program and with other queries. No parts is the caller's mistake, said
/// before the machine is asked anything.
pub fn part_of_memory(parts: u64) -> WcolResult<u64> {
    let bad = |why| WcolError::new(ErrorClass::BadInput, why);
    if parts == 0 {
        return Err(bad(
            "a query's part of the memory is one of 0 parts: give 1 or more",
        ));
    }
    let usable = usable_memory();
    Ok(usable.ok_or_else(|| bad("cannot read the machine's memory: give `memory`"))? / parts)
}

/// A table as a program names it: its name, its files, and what its columns hold, by theirs
/// ([`source_type`]).
pub type Named = (String, Vec<PathBuf>, BTreeMap<String, String>);

/// Tables that queries read one after the other, their files open in between. A query opens them
/// on its own thread, unless one before it did and their files are still the same.
pub struct Connection {
    named: Vec<Named>,
    open: Mutex<Option<Arc<Tables>>>,
}

impl Connection {
    pub fn new(named: Vec<Named>) -> Self {
        Self {
            named,
            open: Mutex::new(None),
        }
    }

    /// Its tables as they are now.
    pub fn tables(&self) -> WcolResult<Arc<Tables>> {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(tables) = open.as_ref().filter(|tables| tables.current()) {
            return Ok(Arc::clone(tables));
        }
        // Let go first, so that a failure leaves nothing of the old files.
        *open = None;
        let tables = self.named.iter().map(table);
        let tables = Tables::open(tables.collect::<WcolResult<_>>()?)?;
        Ok(Arc::clone(open.insert(Arc::new(tables))))
    }

    /// `sql` as a query of its tables as they are now, and the threads it runs on: `asked` of
    /// them, or one for each core. `memory` is what the package found for it, which is looked at
    /// once the tables are open, so that a table that cannot be read is said first.
    pub fn query(
        &self,
        sql: String,
        asked: Option<usize>,
        memory: WcolResult<u64>,
    ) -> WcolResult<(Query, Threads)> {
        let threads = threads(asked);
        let query = Query {
            tables: self.tables()?,
            sql,
            limits: Limits {
                scans: default_scans(threads.workers),
                memory: memory?,
            },
        };
        Ok((query, threads))
    }

    /// Close its files, once the queries that read them have ended.
    pub fn close(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

fn table((name, files, types): &Named) -> WcolResult<Table> {
    let typed = |(column, ty): (&String, &String)| {
        let unknown = || {
            let why = format!("{name}.types.{column} must be {SOURCE_TYPES}");
            WcolError::new(ErrorClass::BadInput, why)
        };
        Ok((column.clone(), source_type(ty).ok_or_else(unknown)?))
    };
    Ok(Table {
        name: name.clone(),
        files: files.clone(),
        types: types.iter().map(typed).collect::<WcolResult<_>>()?,
        uncut: false,
    })
}

/// Whether the CPU and the OS run x86-64-v3, which the packages are built for: a package asks
/// before anything else of its own runs. `is_x86_feature_detected` would say yes unasked: the
/// build assumes the features it asks about.
#[expect(unsafe_code, reason = "CPUID")]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_parts_of_the_memory_is_bad_input_and_no_division() {
        let why = part_of_memory(0).unwrap_err();
        assert_eq!(why.class(), ErrorClass::BadInput);
        let text = "a query's part of the memory is one of 0 parts: give 1 or more";
        assert_eq!(why.as_str(), text);
    }

    #[test]
    fn a_part_of_the_memory_is_its_share() {
        let Some(usable) = usable_memory() else {
            return;
        };
        assert_eq!(part_of_memory(4).unwrap(), usable / 4);
    }
}
