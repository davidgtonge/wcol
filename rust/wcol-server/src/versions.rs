//! Which version of each table queries read. The catalog is asked, and files looked at, every few
//! seconds, beside the queries rather than in them, and a new version's metadata and footers are
//! read before any query is given it: no query waits for either.
//!
//! The tables are named at the start, or else learned: one that a query names is read for those that
//! come after it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::iceberg_table::tables_named;
use wcol_plan::plan::job::IcebergName;
use wcol_remote::concurrent;

use crate::engine::Engine;
use crate::lake::Lake;
use crate::tables::{Table, Version};

/// Tables asked after at once.
pub const AT_ONCE: usize = 8;
/// The most tables learned.
const LEARNED: usize = 1000;
/// How long a table is asked after that no query names.
const WANTED: Duration = Duration::from_secs(60 * 60);
/// How long after a table could not be read, for a reason that lasts, it is asked after again.
const RECHECK: Duration = Duration::from_secs(60);

pub struct Versions {
    tables: Mutex<Vec<Arc<Known>>>,
    /// The database whose tables are learned.
    learned: Option<String>,
    /// How long a version is given out after the catalog last said it is the current one.
    stale: Duration,
}

struct Known {
    table: Table,
    state: Mutex<State>,
}

struct State {
    /// The last version read, and when the catalog was last asked and named it.
    version: Option<(Version, Instant)>,
    /// Why the last refresh failed, if it did, and when.
    failed: Option<(WcolError, Instant)>,
    /// When a query last named it.
    wanted: Instant,
}

/// What is known of a table's version.
pub struct Status {
    pub table: String,
    /// How long ago the catalog named it.
    pub age: Option<Duration>,
    pub failed: Option<WcolError>,
}

impl Versions {
    /// `tables`, each as the catalog has it now. An error if any cannot be read.
    pub fn of(engine: &Engine, tables: Vec<Table>, stale: Duration) -> WcolResult<Self> {
        let versions = Self {
            tables: Mutex::new(tables.into_iter().map(Known::new).collect()),
            learned: None,
            stale,
        };
        versions.refresh(engine)?;
        Ok(versions)
    }

    /// The tables of `database` that queries will name.
    pub fn learned(database: String, stale: Duration) -> Self {
        Self {
            tables: Mutex::default(),
            learned: Some(database),
            stale,
        }
    }

    /// Ask the catalog after every table. One that fails keeps the version it has; the error is
    /// the first such table's.
    pub fn refresh(&self, engine: &Engine) -> WcolResult<()> {
        if self.learned.is_some() {
            self.lock().retain(|known| known.is_wanted());
        }
        let due: Vec<_> = (self.known().into_iter())
            .filter(|known| known.is_due())
            .collect();
        // Each result is a value here, so that one table's failure stops no other's refresh.
        let refreshed = concurrent::map(&due, AT_ONCE, |known| Ok(known.refresh(engine)))?;
        refreshed.into_iter().collect()
    }

    /// Open the connections to `lake`'s store ahead of the queries; whether it is known yet where to.
    /// Where that fails, they open their own.
    pub fn connect(&self, lake: &Lake) -> bool {
        let snapshot = |known: &Arc<Known>| match &known.lock().version {
            Some((Version::Snapshot(snapshot), _)) => Some(snapshot.clone()),
            _ => None,
        };
        let Some(snapshot) = self.known().iter().find_map(snapshot) else {
            return false;
        };
        let _ = lake.connect(&snapshot);
        true
    }

    /// The versions of the tables that `sql` names. Where they are learned, it may name others too: a
    /// query of its WITH looks like one, and planning finds one that is missing.
    pub fn named_in(&self, sql: &str) -> WcolResult<Vec<Version>> {
        let names = tables_named(sql)?;
        if let Some(database) = &self.learned {
            self.learn(&names, database);
        }
        let known = self.known();
        let named = |known: &&Arc<Known>| {
            let own = known.table.name();
            names.iter().any(|name| name.eq_ignore_ascii_case(own))
        };
        let (mut versions, mut unread) = (Vec::new(), None);
        for known in known.iter().filter(named) {
            match known.current(self.stale) {
                Ok(version) => versions.push(version),
                Err(why) if self.learned.is_some() && !known.is_read() => {
                    unread.get_or_insert(why);
                }
                Err(why) => return Err(why),
            }
        }
        if !versions.is_empty() {
            return Ok(versions);
        }
        Err(unread.unwrap_or_else(|| {
            let own: Vec<_> = (known.iter()).map(|known| known.table.name()).collect();
            let why = format!(
                "the query reads none of the tables here: {}",
                own.join(", ")
            );
            WcolError::new(ErrorClass::BadInput, why)
        }))
    }

    /// Have the tables `names` of `database` read at the next refresh.
    fn learn(&self, names: &[&str], database: &str) {
        let mut tables = self.lock();
        for name in names {
            let known = |known: &&Arc<Known>| known.table.name().eq_ignore_ascii_case(name);
            if let Some(known) = tables.iter().find(known) {
                known.lock().wanted = Instant::now();
            } else if tables.len() < LEARNED {
                // As Glue has all names.
                let name = name.to_ascii_lowercase();
                tables.push(Known::new(Table::Iceberg {
                    of: IcebergName {
                        catalog: String::new(),
                        namespace: vec![database.to_owned()],
                        table: name.clone(),
                    },
                    name,
                }));
            }
        }
    }

    pub fn status(&self) -> Vec<Status> {
        let status = |known: &Arc<Known>| {
            let state = known.lock();
            Status {
                table: known.table.name().to_owned(),
                age: state.version.as_ref().map(|(_, named)| named.elapsed()),
                failed: state.failed.as_ref().map(|(why, _)| why.clone()),
            }
        };
        self.known().iter().map(status).collect()
    }

    fn known(&self) -> Vec<Arc<Known>> {
        self.lock().clone()
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Arc<Known>>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Known {
    fn new(table: Table) -> Arc<Self> {
        Arc::new(Self {
            table,
            state: Mutex::new(State {
                version: None,
                failed: None,
                wanted: Instant::now(),
            }),
        })
    }

    fn is_wanted(&self) -> bool {
        self.lock().wanted.elapsed() < WANTED
    }

    /// Whether a version of it was ever read.
    fn is_read(&self) -> bool {
        self.lock().version.is_some()
    }

    /// Whether to ask after it now: not so soon again if it is none that can be read.
    fn is_due(&self) -> bool {
        let state = self.lock();
        match (&state.version, &state.failed) {
            (None, Some((why, at))) if why.class() != ErrorClass::Retryable => {
                at.elapsed() >= RECHECK
            }
            _ => true,
        }
    }

    fn refresh(&self, engine: &Engine) -> WcolResult<()> {
        let asked = Instant::now();
        let refreshed = self.read(engine);
        let mut state = self.lock();
        match refreshed {
            Ok(version) => {
                state.version = Some((version, asked));
                state.failed = None;
                Ok(())
            }
            Err(why) => {
                if state.failed.is_none() {
                    eprintln!("table {}: {why}", self.table.name());
                }
                state.failed = Some((why.clone(), Instant::now()));
                Err(why)
            }
        }
    }

    /// The table's version now, what planning needs of it read.
    fn read(&self, engine: &Engine) -> WcolResult<Version> {
        let held = self.lock().version.as_ref().map(|(held, _)| held.clone());
        engine.read(&self.table, held.as_ref())
    }

    fn current(&self, stale: Duration) -> WcolResult<Version> {
        let state = self.lock();
        match &state.version {
            Some((version, named)) if named.elapsed() <= stale => Ok(version.clone()),
            _ => {
                let why =
                    (state.failed.as_ref()).map_or("it was not read yet", |(why, _)| why.as_str());
                let why = format!(
                    "table {}: its current version is not known: {why}",
                    self.table.name()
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
