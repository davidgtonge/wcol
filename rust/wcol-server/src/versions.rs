//! Which version of each table queries read. The catalog is asked, and files looked at, every few
//! seconds, beside the queries rather than in them, and a new version's metadata and footers are
//! read before any query is given it: no query waits for either. Nor does a table wait for another
//! that is slow, or that nothing is heard of.
//!
//! The tables are named at the start, or else learned: one that a query names is read for those that
//! come after it.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_lake::catalog::CONNECTIONS;
use wcol_plan::plan::iceberg_table::tables_named;
use wcol_plan::plan::job::IcebergName;
use wcol_remote::concurrent;
use wcol_request::stop::{Stop, Watch};
use wcol_tables::engine::Engine;
use wcol_tables::remote::Remote;
use wcol_tables::tables::{Table, Version};

/// Tables asked after at once.
pub(crate) const AT_ONCE: usize = CONNECTIONS;
/// The most names learned. One more takes the place of the one wanted longest ago that was never read,
/// as a WITH's are not, nor those of tables that do not exist.
const LEARNED: usize = 1000;
/// How long a table is asked after that no query names.
const WANTED: Duration = Duration::from_secs(60 * 60);
/// How long after a table could not be read, for a reason that lasts, it is asked after again.
const RECHECK: Duration = Duration::from_secs(60);
/// How long one may take to be read beside the queries. What came of it by then is kept, so that the
/// next time goes further.
const REFRESH_LIMIT: Duration = Duration::from_secs(30);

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
    found: Found,
    /// Whether it is being asked after now.
    is_asked: bool,
    /// When a query last named it.
    wanted: Instant,
}

/// What came of asking after a table the last time.
enum Found {
    /// It was never asked after.
    Nothing,
    Version(Named),
    Failure {
        why: WcolError,
        /// When it was asked after.
        at: Instant,
        /// The last version that was read.
        held: Option<Named>,
    },
}

/// A version, and when the catalog was asked and named it.
#[derive(Clone)]
struct Named(Version, Instant);

/// What there is to do for the tables.
enum Next {
    Refresh(Arc<Known>),
    /// Nothing for so long.
    Wait(Duration),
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
        concurrent::map(&versions.known(), AT_ONCE, |known| {
            known.refresh(engine, None)
        })?;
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

    /// Ask after each table `every` so often, for as long as the process lives. The failure of one is
    /// its queries' and [`Self::status`]'s to tell.
    pub fn keep(&self, engine: &Engine, every: Duration) {
        thread::scope(|scope| {
            let work = || loop {
                match self.next(every) {
                    Next::Refresh(known) => drop(known.refresh(engine, Some(REFRESH_LIMIT))),
                    Next::Wait(time) => thread::sleep(time),
                }
            };
            for _ in 1..AT_ONCE {
                scope.spawn(work);
            }
            work();
        });
    }

    /// The table to refresh next, each of which is asked after `every` so often: the one due longest,
    /// and those that failed last, as they may again hold up whoever asks. They hold up half at most.
    fn next(&self, every: Duration) -> Next {
        let mut tables = self.lock();
        if self.learned.is_some() {
            tables.retain(|known| known.is_wanted());
        }
        let (mut wait, mut held_up) = (every, 0);
        let mut due = Vec::new();
        for known in tables.iter() {
            let state = known.lock();
            let sound = state.found.failed().is_none();
            match state.due_in(every) {
                Some(Duration::ZERO) => {
                    let since = (state.found.at()).map_or(Duration::MAX, |at| at.elapsed());
                    due.push((sound, since, known));
                }
                Some(time) => wait = wait.min(time),
                None => held_up += usize::from(!sound),
            }
        }
        if held_up >= AT_ONCE / 2 {
            due.retain(|(sound, ..)| *sound);
        }
        let Some((.., known)) = due
            .into_iter()
            .max_by_key(|(sound, since, _)| (*sound, *since))
        else {
            return Next::Wait(wait);
        };
        known.lock().is_asked = true;
        Next::Refresh(Arc::clone(known))
    }

    /// Open the connections to the lake's store ahead of the queries; whether it is known yet where to.
    /// Where that fails, they open their own.
    pub fn connect(&self, remote: &Remote) -> bool {
        let snapshot = |known: &Arc<Known>| match known.lock().found.version() {
            Some(Named(Version::Snapshot(snapshot), _)) => Some(snapshot.clone()),
            _ => None,
        };
        let Some(snapshot) = self.known().iter().find_map(snapshot) else {
            return false;
        };
        let _ = remote.connect(&snapshot);
        true
    }

    /// The versions of the tables that `sql` names, each called by its name in the schema `home`.
    /// Where they are learned, it may name others too: a query of its WITH looks like one, and
    /// planning finds one that is missing.
    pub fn named_in(&self, sql: &str, home: &[String]) -> WcolResult<Vec<Version>> {
        let names = tables_named(sql, home)?;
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
                Ok(version) => versions.push(version.at(home)),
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
    fn learn(&self, names: &[String], database: &str) {
        let mut tables = self.lock();
        for name in names {
            let known = |known: &&Arc<Known>| known.table.name().eq_ignore_ascii_case(name);
            if let Some(known) = tables.iter().find(known) {
                known.lock().wanted = Instant::now();
                continue;
            }
            if tables.len() == LEARNED {
                let unread = (tables.iter().enumerate())
                    .filter(|(_, known)| !known.is_read())
                    .min_by_key(|(_, known)| known.lock().wanted);
                let Some((unread, _)) = unread else { continue };
                tables.remove(unread);
            }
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

    pub fn status(&self) -> Vec<Status> {
        let status = |known: &Arc<Known>| {
            let state = known.lock();
            Status {
                table: known.table.name().to_owned(),
                age: (state.found.version()).map(|Named(_, named)| named.elapsed()),
                failed: state.found.failed().cloned(),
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
                found: Found::Nothing,
                is_asked: false,
                wanted: Instant::now(),
            }),
        })
    }

    fn is_wanted(&self) -> bool {
        self.lock().wanted.elapsed() < WANTED
    }

    /// Whether a version of it was ever read.
    fn is_read(&self) -> bool {
        self.lock().found.version().is_some()
    }

    /// Ask after it, for at most `most`, and read its version now, with what planning needs of it.
    fn refresh(&self, engine: &Engine, most: Option<Duration>) -> WcolResult<()> {
        let held = {
            let mut state = self.lock();
            state.is_asked = true;
            state.found.version().cloned()
        };
        let (at, stop) = (Instant::now(), Stop::default());
        let read = || {
            let mut watch = Watch::new(&stop, most, &|| false);
            watch.over(|until| {
                engine.read(&self.table, held.as_ref().map(|Named(held, _)| held), until)
            })
        };
        let read = catch_unwind(AssertUnwindSafe(read)).unwrap_or_else(|_| {
            let why = "a fault while it was read";
            Err(WcolError::new(ErrorClass::Bug, why))
        });
        // Another time it may be.
        let read = read.map_err(|why| match stop.why() {
            Some(_) => WcolError::new(ErrorClass::Retryable, "it could not be read in time"),
            None => why,
        });
        let mut state = self.lock();
        state.is_asked = false;
        match read {
            Ok(version) => {
                state.found = Found::Version(Named(version, at));
                Ok(())
            }
            Err(why) => {
                if state.found.failed().is_none() {
                    eprintln!("table {}: {why}", self.table.name());
                }
                state.found = Found::Failure {
                    why: self.told(&why),
                    at,
                    held,
                };
                Err(why)
            }
        }
    }

    /// `why` it could not be read, for those who ask: of its files on this machine not where they are.
    fn told(&self, why: &WcolError) -> WcolError {
        match self.table {
            Table::Files(_) => {
                let told = "its files could not be read: the server's own output says why";
                WcolError::new(why.class(), told)
            }
            Table::Iceberg { .. } => why.clone(),
        }
    }

    fn current(&self, stale: Duration) -> WcolResult<Version> {
        let state = self.lock();
        match state.found.version() {
            Some(Named(version, named)) if named.elapsed() <= stale => Ok(version.clone()),
            _ => {
                let why = (state.found.failed()).map_or("it was not read yet", WcolError::as_str);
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

impl State {
    /// How long until it is to be asked after, `every` so often: `None` while it is. Not so soon again
    /// if it is none that can be read.
    fn due_in(&self, every: Duration) -> Option<Duration> {
        if self.is_asked {
            return None;
        }
        let every = match &self.found {
            Found::Failure {
                why, held: None, ..
            } if why.class() != ErrorClass::Retryable => every.max(RECHECK),
            _ => every,
        };
        Some((self.found.at()).map_or(Duration::ZERO, |at| every.saturating_sub(at.elapsed())))
    }
}

impl Found {
    /// The last version read.
    fn version(&self) -> Option<&Named> {
        match self {
            Self::Nothing => None,
            Self::Version(named) => Some(named),
            Self::Failure { held, .. } => held.as_ref(),
        }
    }

    /// Why it could not be read the last time, if so.
    fn failed(&self) -> Option<&WcolError> {
        match self {
            Self::Nothing | Self::Version(_) => None,
            Self::Failure { why, .. } => Some(why),
        }
    }

    /// When it was last asked after.
    fn at(&self) -> Option<Instant> {
        match self {
            Self::Nothing => None,
            Self::Version(Named(_, at)) | Self::Failure { at, .. } => Some(*at),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use wcol_data::error::{ErrorClass, WcolError};
    use wcol_lake::Snapshot;
    use wcol_plan::plan::job::IcebergName;

    use super::{Found, Known, Named, Next, Table, Version, Versions, AT_ONCE, LEARNED};

    const EVERY: Duration = Duration::from_secs(5);

    fn versions(tables: &[(&str, u64, Option<ErrorClass>)]) -> Versions {
        let versions = Versions::learned("db".into(), EVERY);
        for (name, ago, failed) in tables {
            let of = IcebergName {
                catalog: String::new(),
                namespace: vec!["db".into()],
                table: (*name).into(),
            };
            let name = String::from(*name);
            let at = Instant::now() - Duration::from_secs(*ago);
            let found = match failed {
                Some(class) => Found::Failure {
                    why: WcolError::new(*class, "it failed"),
                    at,
                    held: None,
                },
                None => {
                    let snapshot = Snapshot {
                        name: name.clone(),
                        of: of.clone(),
                        location: String::new(),
                    };
                    Found::Version(Named(Version::Snapshot(snapshot), at))
                }
            };
            let known = Known::new(Table::Iceberg { name, of });
            known.lock().found = found;
            versions.lock().push(known);
        }
        versions
    }

    /// The tables that are asked after, one after another, none of which ends.
    fn asked(versions: &Versions) -> (Vec<String>, Duration) {
        let mut names = Vec::new();
        loop {
            match versions.next(EVERY) {
                Next::Refresh(known) => names.push(known.table.name().to_owned()),
                Next::Wait(time) => return (names, time),
            }
        }
    }

    #[test]
    fn the_longest_due_is_next_and_one_that_failed_after_all_others() {
        let passing = Some(ErrorClass::Retryable);
        let (names, wait) = asked(&versions(&[
            ("stalled", 50, passing),
            ("a", 6, None),
            ("soon", 3, None),
            ("b", 7, None),
            ("no table", 50, Some(ErrorClass::BadInput)),
        ]));
        assert_eq!(names, ["b", "a", "stalled"]);
        assert!(wait <= Duration::from_secs(2), "{wait:?}");
        assert_eq!(asked(&versions(&[])), (Vec::new(), EVERY));
    }

    /// As a WITH's names are, and those of tables that do not exist.
    #[test]
    fn names_of_no_table_leave_room_for_those_that_are_named_after_them() {
        let versions = versions(&[("read", 0, None)]);
        let named = |name: &str| {
            let sql = format!("SELECT * FROM {name}");
            versions.named_in(&sql, &[]).err().unwrap().to_string()
        };
        for n in 0..LEARNED {
            named(&format!("made_up_{n}"));
        }
        let why = named("new");
        assert!(
            why.contains("table new: its current version is not known"),
            "{why}"
        );
        let names: Vec<_> = (versions.known().iter())
            .map(|known| known.table.name().to_owned())
            .collect();
        assert_eq!(names.len(), LEARNED);
        assert!(names.iter().any(|name| name == "read"));
        assert!(!names
            .iter()
            .any(|name| name == "made_up_0" || name == "made_up_1"));
    }

    #[test]
    fn those_that_failed_leave_some_to_ask_after_others() {
        let failing = [("stalled", 50, Some(ErrorClass::Retryable)); AT_ONCE];
        let versions = versions(&failing);
        assert_eq!(asked(&versions).0.len(), AT_ONCE / 2);
        let sound = self::versions(&[("a", 6, None)]).known();
        versions.lock().extend(sound);
        assert_eq!(asked(&versions).0, ["a"]);
    }
}
