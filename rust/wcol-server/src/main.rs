//! Queries over tables, answered over HTTP ([`wcol_server::server`]): of Parquet or CSV files on this
//! machine, of a catalog's Iceberg tables in S3, or of both:
//!
//! ```text
//! wcol-server --source hits=hits.parquet [--source NAME=FILE,... ...]
//! wcol-server --table orders=sales.orders [--table NAME=NAMESPACE.TABLE ...]
//! curl localhost:8080/query -d 'SELECT COUNT(*) FROM orders'
//! ```
//!
//! It can stand in front of Athena, and answer Athena's own API too, of the Iceberg tables of one
//! database; Athena answers what it does not (`docs/athena.md`):
//!
//! ```text
//! wcol-server --athena sales --listen 0.0.0.0:8080
//! ```
//!
//! With a query as an argument it runs that one, prints the answer as JSON and where its time
//! went to stderr, and ends.
//!
//! - `--types COLUMN=TYPE,...`: columns of the `--source` before it to be read as `DATE`, `TIMESTAMP_S`
//!   or `VARCHAR`, as the `wcol` command's are.
//! - `--dialect duckdb|trino`: whose SQL the queries are; DuckDB's if not given, and Trino's, which is
//!   Athena's too, with `--athena`.
//! - `--listen ADDRESS`: `127.0.0.1:8080` if not given. There is no authentication.
//! - `--host NAME,...`: the names by which clients ask the server, besides its address and `localhost`.
//! - `--at-once N`: queries that run at once, each within an equal share of the memory.
//! - `--heavy BYTES`: queries that scan more, of which half as many run at once, and in
//!   the background; 128 MiB if not given.
//! - `--threads N`: each query's workers; the machine's cores if not given.
//! - `--memory BYTES`: for all queries that run at once; from the machine's if not given.
//! - `--time-limit SECONDS`: a query's; 30 if not given, and none for one from an argument.
//! - `--row-cap N`: the most rows of an answer.
//! - `--cache BYTES`: the most of the disk under `TMPDIR` for blocks of the tables' files. It goes
//!   with the process. Files on this machine are read where they are.
//!
//! `wcol-server --health` alone asks the server at `WCOL_LISTEN` whether it answers queries, for a
//! container without a shell.
//!
//! Each but `--source`, `--types` and `--table` may be in the environment instead, `--at-once` as
//! `WCOL_AT_ONCE`. A flag goes before it.
//!
//! For `--table`, `WCOL_CATALOG_URI`, `WCOL_CATALOG_WAREHOUSE` and `WCOL_CATALOG_TOKEN` in the
//! environment say where the catalog is. S3 and its credentials are found as the AWS tools find them
//! ([`Config::of_process`]), and requests are not signed without any. With `--athena` the catalog is
//! AWS Glue, and the machine's own role is used if there are no others ([`Config::of_services`]).

#![warn(clippy::unwrap_used)]

use std::env;
use std::net::TcpListener;
use std::process::ExitCode;
use std::thread::available_parallelism;
use std::time::{Duration, Instant};

use serde_json::json;
use wcol::command::{parse_source, parse_types};
use wcol::query;
use wcol_data::error::WcolError;
use wcol_host::alloc_track;
use wcol_host::file_at::temp_file;
use wcol_host::usable_memory::{budget_of, usable_memory};
use wcol_plan::plan::job::{Dialect, IcebergName, Sql};
use wcol_remote::s3::{Config, S3};
use wcol_remote::stop::Until;
use wcol_server::athena::Athena;
use wcol_server::aws::Api;
use wcol_server::blocks::Blocks;
use wcol_server::callers::Callers;
use wcol_server::catalog::{self, Catalog, Rest};
use wcol_server::engine::{Engine, Limits};
use wcol_server::lake::{Lake, KEPT_BYTES, S3_REQUESTS};
use wcol_server::room::LARGEST;
use wcol_server::server::{Mode, Server, Settings, Tables};
use wcol_server::stop::{Stop, Watch};
use wcol_server::tables::Table;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "usage: wcol-server [--source NAME=FILE,... [--types COLUMN=TYPE,...] ...] \
                     [--table NAME=NAMESPACE.TABLE ...] [<sql>], or \
                     wcol-server --athena DATABASE, or wcol-server --health; \
                     [--dialect duckdb|trino] [--listen ADDRESS] [--host NAME,...] [--at-once N] \
                     [--heavy BYTES] [--threads N] [--memory BYTES] [--time-limit SECONDS] [--row-cap N] \
                     [--cache BYTES]. Each from --athena on may be in the environment: \
                     WCOL_ATHENA=DATABASE, WCOL_AT_ONCE=N";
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
/// The most bytes of an answer, or this part of the memory where that is less: there is room for
/// [`LARGEST`] of them beside the queries.
const ANSWER_BYTES: u64 = 64 << 20;
const ANSWER_PART: u64 = 32;

/// The flags that the environment may give ([`from_environment`]).
const SETTINGS: [&str; 11] = [
    "--athena",
    "--dialect",
    "--listen",
    "--host",
    "--at-once",
    "--heavy",
    "--threads",
    "--memory",
    "--time-limit",
    "--row-cap",
    "--cache",
];

/// Those of them that are a server's alone.
const SERVING: [&str; 4] = ["--listen", "--host", "--at-once", "--heavy"];

struct Args {
    dialect: Dialect,
    run: Run,
    limits: Limits,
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
        callers: Callers,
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

impl Run {
    /// Its queries that run at once.
    fn at_once(&self) -> usize {
        match self {
            Self::One { .. } => 1,
            Self::Serve { at_once, .. } => *at_once,
        }
    }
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
    let args = parse_args(&given)?;
    alloc_track::fit_pages(Some(args.limits.memory * args.run.at_once() as u64));
    match args.run {
        Run::One { sql, tables } => {
            let engine = engine(&tables, args.cache)?;
            let sql = Sql {
                text: &sql,
                dialect: args.dialect,
            };
            one(&engine, &tables, sql, args.limits)
        }
        Run::Serve {
            of,
            listen,
            callers,
            at_once,
            heavy,
        } => {
            let settings = Settings {
                dialect: args.dialect,
                at_once,
                limits: args.limits,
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
                    let engine = engine(&tables, args.cache)?;
                    Server::new(engine, Mode::Alone(tables), settings)
                }
                Of::Athena(database) => {
                    let (lake, athena) = in_front_of(database, args.cache)?;
                    let engine = Engine { lake: Some(lake) };
                    Server::new(
                        engine,
                        Mode::Beside(Box::new(athena), Tables::Learned),
                        settings,
                    )
                }
            };
            let server = server.map_err(|why| why.to_string())?;
            // Which port, where it was to be any that is free.
            let address = listener.local_addr().map_err(|why| why.to_string())?;
            eprintln!("listening on {address}");
            server.serve(listener, callers);
            Ok(())
        }
    }
}

/// An error unless the server at `address` answers queries.
fn health(address: &str) -> Result<(), String> {
    let asked = ureq::get(&format!("http://{address}/health")).timeout(HEALTH_LIMIT);
    asked.call().map(drop).map_err(|why| why.to_string())
}

fn one(engine: &Engine, tables: &[Table], sql: Sql<'_>, limits: Limits) -> Result<(), String> {
    let stop = Stop::default();
    let answered = Watch::new(&stop, limits.time, &|| false).over(|until| {
        let started = Instant::now();
        let tables = (tables.iter())
            .map(|table| engine.locate(table, None, until))
            .collect::<Result<Vec<_>, _>>()?;
        let opened = started.elapsed();
        let answer = (engine.plan(&tables, sql, limits, until))?.run(limits.workers)?;
        Ok((opened, answer))
    });
    let (opened, answer) = answered.map_err(|why| why.to_string())?;
    println!("{}", answer.json);
    let ms = |time: Duration| time.as_secs_f64() * 1000.0;
    let times = answer.times;
    let total = opened + times.metadata + times.footers + times.plan + times.run;
    eprintln!(
        "{:.0} ms: tables {:.0}, metadata {:.0}, footers {:.0}, plan {:.0}, run {:.0}; {} data files",
        ms(total),
        ms(opened),
        ms(times.metadata),
        ms(times.footers),
        ms(times.plan),
        ms(times.run),
        answer.files,
    );
    if let Some(lake) = &engine.lake {
        let (s3, blocks) = (lake.s3.usage(), lake.blocks.usage());
        let read = s3.bytes as f64 / f64::from(1 << 20);
        eprintln!("S3: {} requests, {read:.1} MiB", s3.requests);
        match blocks.unwritten {
            0 => {}
            blocks => eprintln!("{blocks} blocks were not cached: the disk did not take them"),
        }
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

/// Of what was `given`, before which goes the environment.
fn parse_args(given: &[String]) -> Result<Args, String> {
    // The last of a flag counts.
    let mut args = from_environment().chain(given.iter().cloned());
    let (mut tables, mut athena, mut sql, mut dialect) = (Vec::new(), None, None, None);
    let (mut listen, mut hosts, mut at_once, mut heavy) = (None, Vec::new(), None, None);
    let (mut threads, mut memory, mut time) = (None, None, None);
    let (mut row_cap, mut cache) = (ROW_CAP, CACHE_BYTES);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--source" => tables.push(parse_files(&args.next().ok_or(USAGE)?)?),
            "--types" => {
                let types = parse_types(&args.next().ok_or(USAGE)?)?;
                let Some(Table::Files(files)) = tables.last_mut() else {
                    return Err("--types goes after the --source it types".into());
                };
                files.types = types.into_iter().collect();
            }
            "--table" => tables.push(parse_table(&args.next().ok_or(USAGE)?)?),
            "--athena" => athena = Some(args.next().ok_or(USAGE)?),
            "--dialect" => dialect = Some(parse_dialect(&args.next().ok_or(USAGE)?)?),
            "--listen" => listen = Some(args.next().ok_or(USAGE)?),
            "--host" => {
                let names = args.next().ok_or(USAGE)?;
                hosts = names.split(',').map(str::to_owned).collect();
            }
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
        // Its caller is one, and waits. The environment may be a server's, as an image's is.
        (Some(_), _) if given.iter().any(|arg| SERVING.contains(&arg.as_str())) => {
            return Err(USAGE.into())
        }
        (Some(sql), Of::Tables(tables)) => Run::One { sql, tables },
        (Some(_), Of::Athena(_)) => return Err(USAGE.into()),
        (None, of) => {
            time = time.or(Some(TIME_LIMIT));
            Run::Serve {
                of,
                listen: listen.unwrap_or_else(|| LISTEN.into()),
                callers: Callers::of(hosts)?,
                at_once: at_once.unwrap_or(AT_ONCE),
                heavy: heavy.unwrap_or(HEAVY),
            }
        }
    };
    let share = run.at_once() as u64;
    let kept = match &run {
        Run::One { tables, .. }
        | Run::Serve {
            of: Of::Tables(tables),
            ..
        } if !any_iceberg(tables) => 0,
        // A lake's metadata and footers.
        Run::One { .. } | Run::Serve { .. } => 2 * KEPT_BYTES,
    };
    let all = match memory {
        Some(memory) => memory,
        None => usable_memory().ok_or("cannot read the machine's memory: give --memory")?,
    };
    // One from an argument has no other beside it, and its caller chose its rows.
    let (answer, answers) = match &run {
        Run::One { .. } => (u64::MAX, 0),
        Run::Serve { of, .. } => {
            let answer = ANSWER_BYTES.min(all / ANSWER_PART);
            // Athena's clients may ask for theirs again, for which there is as much room.
            let rooms = match of {
                Of::Tables(_) => 1,
                Of::Athena(_) => 2,
            };
            (answer, rooms * LARGEST * answer)
        }
    };
    let memory = match memory {
        Some(memory) => memory / share,
        None => budget_of(all.saturating_sub(kept + answers), share),
    };
    let workers = threads.unwrap_or_else(|| available_parallelism().map_or(1, |cores| cores.get()));
    let limits = Limits {
        workers,
        memory,
        row_cap,
        answer,
        // Half the cache among them, so that what is fetched is there still when its scan comes
        // to it.
        ahead: cache / 2 / share,
        time,
    };
    Ok(Args {
        dialect: dialect.unwrap_or(usual),
        run,
        limits,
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

/// `orders=a.parquet,b.parquet`: table `orders` of these files.
fn parse_files(source: &str) -> Result<Table, String> {
    let (name, files) = parse_source(source)?;
    Ok(Table::Files(query::Table {
        name,
        files: files.into_iter().map(Into::into).collect(),
        types: Vec::new(),
        uncut: false,
    }))
}

/// `orders=sales.eu.orders`: table `orders` of namespace `sales`, `eu`.
fn parse_table(table: &str) -> Result<Table, String> {
    let parse = || {
        let (name, path) = table.split_once('=')?;
        let (namespace, iceberg) = path.rsplit_once('.')?;
        let namespace: Vec<String> = namespace.split('.').map(str::to_owned).collect();
        let named = !name.is_empty() && !iceberg.is_empty();
        (named && !namespace.iter().any(String::is_empty)).then(|| Table::Iceberg {
            name: name.into(),
            of: IcebergName {
                // The one the environment names.
                catalog: String::new(),
                namespace,
                table: iceberg.into(),
            },
        })
    };
    parse().ok_or_else(|| format!("--table takes NAME=NAMESPACE.TABLE, not {table:?}"))
}

fn any_iceberg(tables: &[Table]) -> bool {
    (tables.iter()).any(|table| matches!(table, Table::Iceberg { .. }))
}

/// What reads `tables`: with no lake if none is in one.
fn engine(tables: &[Table], cache: u64) -> Result<Engine, String> {
    let lake = any_iceberg(tables).then(|| lake(cache)).transpose()?;
    Ok(Engine { lake })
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
        glue.ask("GetDatabase", &json!({ "Name": database }), &Until::Never)?;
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
