//! Which version of each table queries read. The catalog is asked every few seconds, beside the
//! queries rather than in them, and a new version's metadata and footers are read before any
//! query is given it: no query waits for either.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::iceberg_table::tables_named;
use wcol_remote::concurrent;

use crate::lake::{Lake, Table, Version};

/// Tables asked after at once.
const AT_ONCE: usize = 8;

pub struct Versions {
    tables: Vec<Known>,
    /// How long a version is given out after the catalog last said it is the current one.
    stale: Duration,
}

struct Known {
    table: Table,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The last version read, and when the catalog was last asked and named it.
    version: Option<(Version, Instant)>,
    /// Why the last refresh failed, if it did.
    failed: Option<WcolError>,
}

/// What is known of a table's version.
pub struct Status<'a> {
    pub table: &'a str,
    /// How long ago the catalog named it.
    pub age: Option<Duration>,
    pub failed: Option<WcolError>,
}

impl Versions {
    /// `tables`, each as the catalog has it now. An error if any cannot be read.
    pub fn of(lake: &Lake, tables: Vec<Table>, stale: Duration) -> WcolResult<Self> {
        let known = |table| Known {
            table,
            state: Mutex::default(),
        };
        let versions = Self {
            tables: tables.into_iter().map(known).collect(),
            stale,
        };
        versions.refresh(lake)?;
        Ok(versions)
    }

    /// Ask the catalog after every table. One that fails keeps the version it has; the error is
    /// the first such table's.
    pub fn refresh(&self, lake: &Lake) -> WcolResult<()> {
        // Each result is a value here, so that one table's failure stops no other's refresh.
        let refreshed = concurrent::map(&self.tables, AT_ONCE, |known| Ok(known.refresh(lake)))?;
        refreshed.into_iter().collect()
    }

    /// Open the store's connections ahead of the queries. Where that fails, they open their own.
    pub fn connect(&self, lake: &Lake) {
        let version = |known: &Known| Some(known.lock().version.as_ref()?.0.clone());
        if let Some(version) = self.tables.iter().find_map(version) {
            let _ = lake.connect(&version);
        }
    }

    /// The versions of the tables that `sql` names.
    pub fn named_in(&self, sql: &str) -> WcolResult<Vec<Version>> {
        let names = tables_named(sql)?;
        let named = |known: &&Known| {
            let own = &known.table.name;
            names.iter().any(|name| name.eq_ignore_ascii_case(own))
        };
        let versions: Vec<_> = (self.tables.iter().filter(named))
            .map(|known| known.current(self.stale))
            .collect::<WcolResult<_>>()?;
        if versions.is_empty() {
            let own: Vec<_> = (self.tables.iter())
                .map(|known| known.table.name.as_str())
                .collect();
            let why = format!(
                "the query reads none of the tables here: {}",
                own.join(", ")
            );
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
        Ok(versions)
    }

    pub fn status(&self) -> impl Iterator<Item = Status<'_>> {
        self.tables.iter().map(|known| {
            let state = known.lock();
            Status {
                table: &known.table.name,
                age: state.version.as_ref().map(|(_, named)| named.elapsed()),
                failed: state.failed.clone(),
            }
        })
    }
}

impl Known {
    fn refresh(&self, lake: &Lake) -> WcolResult<()> {
        let asked = Instant::now();
        let refreshed = self.read(lake);
        let mut state = self.lock();
        match refreshed {
            Ok(version) => {
                state.version = Some((version, asked));
                state.failed = None;
                Ok(())
            }
            Err(why) => {
                if state.failed.is_none() {
                    eprintln!("table {}: {why}", self.table.name);
                }
                state.failed = Some(why.clone());
                Err(why)
            }
        }
    }

    /// The table's version now, what planning needs of it read.
    fn read(&self, lake: &Lake) -> WcolResult<Version> {
        let version = lake.locate(&self.table)?;
        let held = self.lock().version.as_ref().map(|(held, _)| held.clone());
        if held.as_ref() != Some(&version) {
            lake.warm(&version)?;
        }
        Ok(version)
    }

    fn current(&self, stale: Duration) -> WcolResult<Version> {
        let state = self.lock();
        match &state.version {
            Some((version, named)) if named.elapsed() <= stale => Ok(version.clone()),
            _ => {
                let why = state.failed.as_ref().map_or("", WcolError::as_str);
                let why = format!(
                    "table {}: its current version is not known: {why}",
                    self.table.name
                );
                Err(WcolError::new(ErrorClass::Retryable, why))
            }
        }
    }

    /// The state, which every holder leaves whole.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
