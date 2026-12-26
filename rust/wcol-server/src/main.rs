//! Queries over Iceberg tables in S3, answered over HTTP ([`wcol_server::server`]):
//!
//! ```text
//! wcol-server --table orders=sales.orders [--table NAME=NAMESPACE.TABLE ...]
//! curl localhost:8080/query -d 'SELECT COUNT(*) FROM orders'
//! ```
//!
//! In front of Athena it answers Athena's own API too, of the Iceberg tables of one database, and
//! Athena answers what it does not (`docs/athena.md`):
//!
//! ```text
//! wcol-server --athena sales --listen 0.0.0.0:8080
//! ```
//!
//! With a query as an argument it runs that one, prints the answer as JSON and where its time
//! went to stderr, and ends.
//!
//! - `--dialect duckdb|trino`: whose SQL the queries are; DuckDB's if not given, and Trino's, which is
//!   Athena's too, with `--athena`.
//! - `--listen ADDRESS`: `127.0.0.1:8080` if not given. There is no authentication.
//! - `--at-once N`: queries that run at once, each within an equal share of the memory.
//! - `--heavy BYTES`: queries that scan more, of which half as many run at once, and in
//!   the background; 128 MiB if not given.
//! - `--threads N`: each query's workers; the machine's cores if not given.
//! - `--memory BYTES`: for all queries that run at once; from the machine's if not given.
//! - `--time-limit SECONDS`: a query's; 30 if not given, and none for one from an argument.
//! - `--row-cap N`: the most rows of an answer.
//! - `--cache BYTES`: the most of the disk under `TMPDIR` for blocks of the tables' files. It goes
//!   with the process.
//!
//! `wcol-server --health` alone asks the server at `WCOL_LISTEN` whether it answers queries, for a
//! container without a shell.
//!
//! Each of these, but `--table`, may be in the environment instead, `--at-once` as `WCOL_AT_ONCE`.
//! A flag goes before it.
//!
//! `WCOL_CATALOG_URI`, `WCOL_CATALOG_WAREHOUSE` and `WCOL_CATALOG_TOKEN` in the environment say where
//! the catalog is. S3 and its credentials are found as the AWS tools find them
//! ([`Config::of_process`]), and requests are not signed without any. With `--athena` the catalog is
//! AWS Glue, and the machine's own role is used if there are no others ([`Config::of_services`]).

use std::env;
use std::net::TcpListener;
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::thread::available_parallelism;
use std::time::{Duration, Instant};

use serde_json::json;
use wcol::file_at::temp_file;
use wcol::native_job::remote_scans;
use wcol::usable_memory::{budget_of, usable_memory};
use wcol_data::error::WcolError;
use wcol_plan::plan::job::{Dialect, IcebergName, Sql};
use wcol_remote::s3::{Config, S3};
use wcol_server::athena::Athena;
use wcol_server::aws::Api;
use wcol_server::blocks::Blocks;
use wcol_server::catalog::{self, Catalog, Rest};
use wcol_server::lake::{Lake, Limits, Table, KEPT_BYTES, S3_REQUESTS};
use wcol_server::server::{Server, Settings, Tables};

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "usage: wcol-server --table NAME=NAMESPACE.TABLE [--table ...] [<sql>], or \
                     wcol-server --athena DATABASE, or wcol-server --health; \
                     [--dialect duckdb|trino] [--listen ADDRESS] [--at-once N] [--heavy BYTES] [--threads N] [--memory BYTES] \
                     [--time-limit SECONDS] [--row-cap N] [--cache BYTES]. \
                     Each but --table may be in the environment: WCOL_ATHENA=DATABASE, WCOL_AT_ONCE=N";
const LISTEN: &str = "127.0.0.1:8080";
/// On 10 cores, of 1 to 10 at once, this gave 16 clients the shortest waits at the 95th percentile.
const AT_ONCE: usize = 4;
/// Of 100M rows of ClickBench's hits, on 10 cores: queries for a dashboard scanned up to 77 MiB, in
/// about 0.1 s; those that took 0.7 to 2 s, 222 MiB and more.
const HEAVY: u64 = 128 << 20;
const TIME_LIMIT: Duration = Duration::from_secs(30);
/// Longer than a crowd of the queries this is for takes, and well under a client's patience.
const WAIT: Duration = Duration::from_secs(5);
/// Well under a client's patience with one request.
const HOLD: Duration = Duration::from_secs(2);
/// It answers at once, whatever its queries do.
const HEALTH_LIMIT: Duration = Duration::from_secs(3);
const REFRESH: Duration = Duration::from_secs(5);
/// Rather an answer a minute old than none while a catalog restarts.
const STALE: Duration = Duration::from_secs(60);
/// Rows an answer may hold before it is cut short, as the `wcol` command has it.
const ROW_CAP: u32 = 100_000;
const CACHE_BYTES: u64 = 1 << 30;

/// The flags that the environment may give ([`from_environment`]).
const SETTINGS: [&str; 10] = [
    "--athena",
    "--dialect",
    "--listen",
    "--at-once",
    "--heavy",
    "--threads",
    "--memory",
    "--time-limit",
    "--row-cap",
    "--cache",
];

struct Args {
    dialect: Dialect,
    run: Run,
    limits: Limits,
    workers: usize,
    cache: u64,
}

enum Run {
    One {
        sql: String,
        tables: Vec<Table>,
    },
    Serve {
        of: Of,
        listen: String,
        at_once: usize,
        heavy: u64,
    },
}

/// Whose queries are answered.
enum Of {
    Tables(Vec<Table>),
    /// Of this database of Athena's.
    Athena(String),
}

fn main() -> ExitCode {
    #[cfg(target_os = "linux")]
    end_when_told();
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("{why}");
            ExitCode::FAILURE
        }
    }
}

/// End at a SIGTERM. A process does so by itself, unless it is a container's first: then the system
/// drops the signal, and whoever stops the container waits, and kills it.
#[cfg(target_os = "linux")]
fn end_when_told() {
    extern "C" fn end(_: libc::c_int) {
        // SAFETY: a signal handler may call it.
        unsafe { libc::_exit(0) }
    }
    // SAFETY: `end` is a handler's function, and calls only what one may.
    unsafe { libc::signal(libc::SIGTERM, end as *const () as libc::sighandler_t) };
}

fn run() -> Result<(), String> {
    let given: Vec<String> = env::args().skip(1).collect();
    if given == ["--health"] {
        return health(&set("WCOL_LISTEN").unwrap_or_else(|| LISTEN.into()));
    }
    // The last of a flag counts.
    let args = parse_args(from_environment().chain(given))?;
    match args.run {
        Run::One { sql, tables } => {
            let lake = lake(args.cache)?;
            let sql = Sql {
                text: &sql,
                dialect: args.dialect,
            };
            one(&lake, &tables, sql, args.limits, args.workers)
        }
        Run::Serve {
            of,
            listen,
            at_once,
            heavy,
        } => {
            let settings = Settings {
                dialect: args.dialect,
                at_once,
                limits: args.limits,
                workers: args.workers,
                heavy,
                wait: WAIT,
                hold: HOLD,
                refresh: REFRESH,
                stale: STALE,
            };
            // Before the tables are read, so that an address in use shows at once.
            let listener = TcpListener::bind(&listen).map_err(|why| format!("{listen}: {why}"))?;
            let server = match of {
                Of::Tables(tables) => {
                    Server::new(lake(args.cache)?, Tables::Named(tables), settings, None)
                }
                Of::Athena(database) => {
                    let (lake, athena) = in_front_of(database, args.cache)?;
                    Server::new(lake, Tables::Learned, settings, Some(athena))
                }
            };
            let server = server.map_err(|why| why.to_string())?;
            // Which port, where it was to be any that is free.
            let address = listener.local_addr().map_err(|why| why.to_string())?;
            eprintln!("listening on {address}");
            server.serve(listener);
            Ok(())
        }
    }
}

/// An error unless the server at `address` answers queries.
fn health(address: &str) -> Result<(), String> {
    let asked = ureq::get(&format!("http://{address}/health")).timeout(HEALTH_LIMIT);
    asked.call().map(drop).map_err(|why| why.to_string())
}

fn one(
    lake: &Lake,
    tables: &[Table],
    sql: Sql<'_>,
    limits: Limits,
    workers: usize,
) -> Result<(), String> {
    let started = Instant::now();
    let tables = (tables.iter())
        .map(|table| lake.locate(table))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|why| why.to_string())?;
    let catalog = started.elapsed();
    let answer = (lake.plan(&tables, sql, limits))
        .and_then(|planned| planned.run(workers, &AtomicBool::new(false)))
        .map_err(|why| why.to_string())?;
    println!("{}", answer.json);
    let ms = |time: Duration| time.as_secs_f64() * 1000.0;
    let (times, usage) = (answer.times, lake.s3.usage());
    let total = catalog + times.metadata + times.footers + times.plan + times.run;
    eprintln!(
        "{:.0} ms: catalog {:.0}, metadata {:.0}, footers {:.0}, plan {:.0}, run {:.0}; \
         {} data files, {} requests, {:.1} MiB",
        ms(total),
        ms(catalog),
        ms(times.metadata),
        ms(times.footers),
        ms(times.plan),
        ms(times.run),
        answer.files,
        usage.requests,
        usage.bytes as f64 / f64::from(1 << 20),
    );
    match lake.blocks.usage().unwritten {
        0 => {}
        blocks => eprintln!("{blocks} blocks were not cached: the disk did not take them"),
    }
    Ok(())
}

/// The flags of [`SETTINGS`] that the environment sets, each with its value.
fn from_environment() -> impl Iterator<Item = String> {
    SETTINGS.into_iter().flat_map(|flag| {
        let name = flag.replacen("--", "WCOL_", 1).replace('-', "_");
        let flag = set(&name.to_uppercase()).map(|value| [flag.to_owned(), value]);
        flag.into_iter().flatten()
    })
}

/// The variable `name` of the environment, unless it is empty.
fn set(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let (mut tables, mut athena, mut sql, mut dialect) = (Vec::new(), None, None, None);
    let (mut listen, mut at_once, mut heavy) = (None, None, None);
    let (mut threads, mut memory, mut time) = (None, None, None);
    let (mut row_cap, mut cache) = (ROW_CAP, CACHE_BYTES);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--table" => tables.push(parse_table(&args.next().ok_or(USAGE)?)?),
            "--athena" => athena = Some(args.next().ok_or(USAGE)?),
            "--dialect" => dialect = Some(parse_dialect(&args.next().ok_or(USAGE)?)?),
            "--listen" => listen = Some(args.next().ok_or(USAGE)?),
            "--at-once" => at_once = Some(positive(args.next(), "--at-once")?),
            "--heavy" => heavy = Some(number(args.next(), "--heavy")?),
            "--threads" => threads = Some(positive(args.next(), "--threads")?),
            "--memory" => memory = Some(number::<u64>(args.next(), "--memory")?),
            "--time-limit" => {
                time = Some(Duration::from_secs(number(args.next(), "--time-limit")?));
            }
            "--row-cap" => row_cap = number(args.next(), "--row-cap")?,
            "--cache" => cache = number(args.next(), "--cache")?,
            _ if arg.starts_with("--") || sql.is_some() => return Err(USAGE.into()),
            _ => sql = Some(arg),
        }
    }
    let (of, usual) = match (tables.is_empty(), athena) {
        (false, None) => (Of::Tables(tables), Dialect::default()),
        (true, Some(database)) => (Of::Athena(database), Dialect::Trino),
        _ => return Err(USAGE.into()),
    };
    let run = match (sql, of) {
        // Its caller is one, and waits.
        (Some(_), _) if listen.is_some() || at_once.is_some() || heavy.is_some() => {
            return Err(USAGE.into())
        }
        (Some(sql), Of::Tables(tables)) => Run::One { sql, tables },
        (Some(_), Of::Athena(_)) => return Err(USAGE.into()),
        (None, of) => {
            time = time.or(Some(TIME_LIMIT));
            Run::Serve {
                of,
                listen: listen.unwrap_or_else(|| LISTEN.into()),
                at_once: at_once.unwrap_or(AT_ONCE),
                heavy: heavy.unwrap_or(HEAVY),
            }
        }
    };
    let share = match run {
        Run::One { .. } => 1,
        Run::Serve { at_once, .. } => at_once as u64,
    };
    let memory = match memory {
        Some(memory) => memory / share,
        // Beside the metadata and the footers.
        None => usable_memory()
            .map(|usable| budget_of(usable.saturating_sub(2 * KEPT_BYTES), share))
            .ok_or("cannot read the machine's memory: give --memory")?,
    };
    let workers = threads.unwrap_or_else(|| available_parallelism().map_or(1, |cores| cores.get()));
    let limits = Limits {
        scans: remote_scans(workers, memory),
        memory,
        row_cap,
        // Half the cache among them, so that what is fetched is there still when its scan comes
        // to it.
        ahead: cache / 2 / share,
        time,
    };
    Ok(Args {
        dialect: dialect.unwrap_or(usual),
        run,
        limits,
        workers,
        cache,
    })
}

fn positive(value: Option<String>, flag: &str) -> Result<usize, String> {
    match number(value, flag)? {
        0 => Err(format!("{flag} must be positive")),
        number => Ok(number),
    }
}

fn number<T: std::str::FromStr>(value: Option<String>, flag: &str) -> Result<T, String> {
    value
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| format!("{flag} needs a number"))
}

fn parse_dialect(name: &str) -> Result<Dialect, String> {
    match name {
        "duckdb" => Ok(Dialect::DuckDb),
        "trino" => Ok(Dialect::Trino),
        _ => Err(format!("--dialect takes duckdb or trino, not {name:?}")),
    }
}

/// `orders=sales.eu.orders`: table `orders` of namespace `sales`, `eu`.
fn parse_table(table: &str) -> Result<Table, String> {
    let parse = || {
        let (name, path) = table.split_once('=')?;
        let (namespace, iceberg) = path.rsplit_once('.')?;
        let namespace: Vec<String> = namespace.split('.').map(str::to_owned).collect();
        let named = !name.is_empty() && !iceberg.is_empty();
        (named && !namespace.iter().any(String::is_empty)).then(|| Table {
            name: name.into(),
            iceberg: IcebergName {
                // The one the environment names.
                catalog: String::new(),
                namespace,
                table: iceberg.into(),
            },
        })
    };
    parse().ok_or_else(|| format!("--table takes NAME=NAMESPACE.TABLE, not {table:?}"))
}

fn lake(cache: u64) -> Result<Lake, String> {
    let catalog = catalog::Config {
        uri: set("WCOL_CATALOG_URI").ok_or("WCOL_CATALOG_URI is not set")?,
        warehouse: set("WCOL_CATALOG_WAREHOUSE"),
        token: set("WCOL_CATALOG_TOKEN"),
    };
    let s3 = Config::of_process().map_err(|why| why.to_string())?;
    lake_of(Catalog::Rest(Rest::new(catalog)), s3, cache)
}

/// Athena, and a lake of what it reads of `database`.
fn in_front_of(database: String, cache: u64) -> Result<(Lake, Athena), String> {
    let connect = || {
        let [s3, athena, glue] = Config::of_services(["s3", "athena", "glue"])?;
        let (athena, glue) = (Api::athena(athena)?, Api::glue(glue)?);
        // So that a wrong role, region or database shows now.
        glue.ask("GetDatabase", &json!({ "Name": database }))?;
        Ok::<_, WcolError>((s3, athena, glue))
    };
    let (s3, api, glue) = connect().map_err(|why| why.to_string())?;
    eprintln!("database {database} in {}", s3.region);
    let athena = Athena { api, database };
    Ok((lake_of(Catalog::Glue(glue), s3, cache)?, athena))
}

fn lake_of(catalog: Catalog, s3: Config, cache: u64) -> Result<Lake, String> {
    let blocks = temp_file()
        .and_then(|file| Blocks::new(file, cache))
        .map_err(|err| format!("the block cache's file: {err}"))?;
    Ok(Lake::new(catalog, S3::new(s3, S3_REQUESTS), blocks))
}
