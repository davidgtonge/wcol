//! For WCOL's own crates, and hidden from the docs: programs ask a [`query`](crate::query).
//!
//! What a package that has WCOL inside it needs, whatever its language: the Node.js add-on
//! (`wcol-nodejs`) and the Python extension module (`wcol-python`). They take the same tables,
//! options and defaults, and tell failures apart by the same codes.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::available_parallelism;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

use crate::open_file::is_elsewhere;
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

pub use crate::answer::PANICKED;
pub use crate::open_file::path_failed;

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

/// Where the files of a program's tables may be.
pub enum Files {
    /// On this machine.
    Here,
    /// Here, or where its [`Stores`](crate::remote::Stores) read too, in S3 and perhaps at URLs: for
    /// a program that says so, as whoever names its files then reads with its credentials, from its
    /// network.
    #[cfg(feature = "remote")]
    HereOrS3(crate::remote::Stores),
}

impl Files {
    #[cfg_attr(
        not(feature = "remote"),
        expect(unused_variables, reason = "nothing waits for a file here")
    )]
    fn open(&self, tables: Vec<Table>, until: &Until) -> WcolResult<Tables> {
        match self {
            Self::Here => Tables::open(tables),
            #[cfg(feature = "remote")]
            Self::HereOrS3(stores) => stores.open(tables, until),
        }
    }
}

/// Tables that queries read, one after the other or several at once, their files open in between. A
/// query opens them on its own thread, unless one before it did and their files are still the same.
/// Those elsewhere are opened for each query: to ask whether they are the same would be as many
/// requests.
pub struct Connection {
    named: Vec<Named>,
    files: Files,
    open: Mutex<Option<Arc<Tables>>>,
    /// Held while files here are opened, so that queries that start together open them once.
    opening: Mutex<()>,
}

impl Connection {
    pub fn new(named: Vec<Named>, files: Files) -> Self {
        Self {
            named,
            files,
            open: Mutex::new(None),
            opening: Mutex::new(()),
        }
    }

    /// Its tables as they are now, a file elsewhere waited for `until` then.
    fn tables(&self, until: &Until) -> WcolResult<Arc<Tables>> {
        let mut files = self.named.iter().flat_map(|(_, files, _)| files);
        // A server may take long to answer, which is no other query's wait.
        let here = !files.any(|file| is_elsewhere(file));
        let _opening = here.then(|| self.opening.lock().unwrap_or_else(PoisonError::into_inner));
        // Not held as files are opened: `close` waits for no one.
        let open = || self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = open().clone();
        if let Some(tables) = kept.filter(|tables| tables.current()) {
            return Ok(tables);
        }
        // Let go first, so that a failure leaves nothing of the old files.
        *open() = None;
        let named = self.named.iter().map(table);
        let tables = Arc::new((self.files).open(named.collect::<WcolResult<_>>()?, until)?);
        *open() = Some(Arc::clone(&tables));
        Ok(tables)
    }

    /// `sql` as a query of its tables as they are now, and the threads it runs on: `asked` of
    /// them, or one for each core. `memory` is what the package found for it, which is looked at
    /// once the tables are open, so that a table that cannot be read is said first. What the query
    /// reads of a file elsewhere is waited for `until` then.
    pub fn query(
        &self,
        sql: String,
        asked: Option<usize>,
        memory: WcolResult<u64>,
        until: &Until,
    ) -> WcolResult<(Query, Threads)> {
        let tables = self.tables(until)?;
        let cores = || available_parallelism().map_or(1, usize::from);
        let threads = tables.threads(asked.unwrap_or_else(cores));
        let memory = memory?;
        let limits = Limits::new(tables.scans(threads.workers, memory), memory);
        Ok((Query::new(tables, sql, limits), threads))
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
    let mut table = Table::new(name, files.clone());
    table.types = types.iter().map(typed).collect::<WcolResult<_>>()?;
    Ok(table)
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
