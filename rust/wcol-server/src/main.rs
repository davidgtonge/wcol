//! Queries over Iceberg tables in S3, answered over HTTP ([`wcol_server::server`]):
//!
//! ```text
//! wcol-server --table orders=sales.orders [--table NAME=NAMESPACE.TABLE ...]
//! curl localhost:8080/query -d 'SELECT COUNT(*) FROM orders'
//! ```
//!
//! With a query as an argument it runs that one, prints the answer as JSON and where its time
//! went to stderr, and ends.
//!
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
//! The environment says where the tables are: `WCOL_CATALOG_URI`, `WCOL_CATALOG_WAREHOUSE` and
//! `WCOL_CATALOG_TOKEN` for the catalog; `AWS_REGION`, `AWS_ENDPOINT_URL_S3`, `AWS_ACCESS_KEY_ID`,
//! `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` for S3, whose requests are not signed without a
//! key.

use std::env;
use std::net::TcpListener;
use std::process::ExitCode;
use std::thread::available_parallelism;
use std::time::{Duration, Instant};

use wcol::file_at::temp_file;
use wcol::usable_memory::{budget_of, usable_memory};
use wcol_plan::plan::job::IcebergName;
use wcol_server::blocks::Blocks;
use wcol_server::catalog::{self, Catalog};
use wcol_server::lake::{scans, Lake, Limits, Table, KEPT_BYTES, S3_REQUESTS};
use wcol_server::s3::{self, Credentials, S3};
use wcol_server::server::{Server, Settings};

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "usage: wcol-server --table NAME=NAMESPACE.TABLE [--table ...] [<sql>] \
                     [--listen ADDRESS] [--at-once N] [--heavy BYTES] [--threads N] [--memory BYTES] \
                     [--time-limit SECONDS] [--row-cap N] [--cache BYTES]";
const LISTEN: &str = "127.0.0.1:8080";
/// On 10 cores, of 1 to 10 at once, this gave 16 clients the shortest waits at the 95th percentile.
const AT_ONCE: usize = 4;
/// Of 100M rows of ClickBench's hits, on 10 cores: queries for a dashboard scanned up to 77 MiB, in
/// about 0.1 s; those that took 0.7 to 2 s, 222 MiB and more.
const HEAVY: u64 = 128 << 20;
const TIME_LIMIT: Duration = Duration::from_secs(30);
/// Longer than a crowd of the queries this is for takes, and well under a client's patience.
const WAIT: Duration = Duration::from_secs(5);
const REFRESH: Duration = Duration::from_secs(5);
/// Rather an answer a minute old than none while a catalog restarts.
const STALE: Duration = Duration::from_secs(60);
/// Rows an answer may hold before it is cut short, as the `wcol` command has it.
const ROW_CAP: u32 = 100_000;
const CACHE_BYTES: u64 = 1 << 30;

struct Args {
    tables: Vec<Table>,
    run: Run,
    limits: Limits,
    workers: usize,
    cache: u64,
}

enum Run {
    One {
        sql: String,
    },
    Serve {
        listen: String,
        at_once: usize,
        heavy: u64,
    },
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("{why}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let args = parse_args(env::args().skip(1))?;
    let lake = lake(args.cache)?;
    match args.run {
        Run::One { sql } => one(&lake, &args.tables, &sql, args.limits, args.workers),
        Run::Serve {
            listen,
            at_once,
            heavy,
        } => {
            let settings = Settings {
                at_once,
                limits: args.limits,
                workers: args.workers,
                heavy,
                wait: WAIT,
                refresh: REFRESH,
                stale: STALE,
            };
            // Before the tables are read, so that an address in use shows at once.
            let listener = TcpListener::bind(&listen).map_err(|why| format!("{listen}: {why}"))?;
            let server =
                Server::new(lake, args.tables, settings, None).map_err(|why| why.to_string())?;
            eprintln!("listening on {listen}");
            server.serve(listener);
            Ok(())
        }
    }
}

fn one(
    lake: &Lake,
    tables: &[Table],
    sql: &str,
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
        .and_then(|planned| planned.run(workers))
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

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let (mut tables, mut sql) = (Vec::new(), None);
    let (mut listen, mut at_once, mut heavy) = (None, None, None);
    let (mut threads, mut memory, mut time) = (None, None, None);
    let (mut row_cap, mut cache) = (ROW_CAP, CACHE_BYTES);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--table" => tables.push(parse_table(&args.next().ok_or(USAGE)?)?),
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
    if tables.is_empty() {
        return Err(USAGE.into());
    }
    let run = match sql {
        // Its caller is one, and waits.
        Some(_) if listen.is_some() || at_once.is_some() || heavy.is_some() => {
            return Err(USAGE.into())
        }
        Some(sql) => Run::One { sql },
        None => {
            time = time.or(Some(TIME_LIMIT));
            Run::Serve {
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
        scans: scans(workers, memory),
        memory,
        row_cap,
        // Half the cache among them, so that what is fetched is there still when its scan comes
        // to it.
        ahead: cache / 2 / share,
        time,
    };
    Ok(Args {
        tables,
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
    let set = |name: &str| env::var(name).ok().filter(|value| !value.is_empty());
    let region = set("AWS_REGION").unwrap_or_else(|| "us-east-1".into());
    let endpoint =
        set("AWS_ENDPOINT_URL_S3").unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
    let credentials = match (set("AWS_ACCESS_KEY_ID"), set("AWS_SECRET_ACCESS_KEY")) {
        (Some(access_key_id), Some(secret_access_key)) => Some(Credentials {
            access_key_id,
            secret_access_key,
            session_token: set("AWS_SESSION_TOKEN"),
        }),
        (None, None) => None,
        _ => {
            return Err("give both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, or neither".into())
        }
    };
    let catalog = catalog::Config {
        uri: set("WCOL_CATALOG_URI").ok_or("WCOL_CATALOG_URI is not set")?,
        warehouse: set("WCOL_CATALOG_WAREHOUSE"),
        token: set("WCOL_CATALOG_TOKEN"),
    };
    let s3 = s3::Config {
        endpoint,
        region,
        credentials,
    };
    let blocks = temp_file()
        .and_then(|file| Blocks::new(file, cache))
        .map_err(|err| format!("the block cache's file: {err}"))?;
    Ok(Lake::new(
        Catalog::new(catalog),
        S3::new(s3, S3_REQUESTS),
        blocks,
    ))
}
