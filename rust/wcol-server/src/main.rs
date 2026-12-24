//! Run one query over Iceberg tables in S3:
//!
//! ```text
//! wcol-server --table orders=sales.orders [--table NAME=NAMESPACE.TABLE ...] \
//!     'SELECT COUNT(*) FROM orders' [--threads N] [--memory BYTES] [--row-cap N] \
//!     [--cache BYTES]
//! ```
//!
//! `--cache` is the most of the disk under `TMPDIR` for blocks of the tables' files (default:
//! 1 GiB), which one query shares among its scans. It goes with the process.
//!
//! The answer prints as JSON, then where its time went to stderr. The environment says where the
//! tables are: `WCOL_CATALOG_URI`, `WCOL_CATALOG_WAREHOUSE` and `WCOL_CATALOG_TOKEN` for the
//! catalog; `AWS_REGION`, `AWS_ENDPOINT_URL_S3`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
//! `AWS_SESSION_TOKEN` for S3, whose requests are not signed without a key.

use std::env;
use std::process::ExitCode;
use std::thread::available_parallelism;
use std::time::Duration;

use wcol::file_at::temp_file;
use wcol::usable_memory::{budget_of, usable_memory};
use wcol_plan::plan::job::IcebergName;
use wcol_server::blocks::Blocks;
use wcol_server::catalog::{self, Catalog};
use wcol_server::lake::{scans, Lake, Limits, Table, CONNECTIONS};
use wcol_server::s3::{self, Credentials, S3};

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "usage: wcol-server --table NAME=NAMESPACE.TABLE [--table ...] <sql> \
                     [--threads N] [--memory BYTES] [--row-cap N] [--cache BYTES]";
/// Rows an answer may hold before it is cut short, as the `wcol` command has it.
const ROW_CAP: u32 = 100_000;
const CACHE_BYTES: u64 = 1 << 30;

struct Args {
    tables: Vec<Table>,
    sql: String,
    limits: Limits,
    cache: u64,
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
    let answer = lake
        .query(&args.tables, &args.sql, args.limits)
        .map_err(|why| why.to_string())?;
    println!("{}", answer.json);
    let ms = |time: Duration| time.as_secs_f64() * 1000.0;
    let (times, usage) = (answer.times, lake.s3.usage());
    let total = times.catalog + times.metadata + times.footers + times.plan + times.run;
    eprintln!(
        "{:.0} ms: catalog {:.0}, metadata {:.0}, footers {:.0}, plan {:.0}, run {:.0}; \
         {} data files, {} requests, {:.1} MiB",
        ms(total),
        ms(times.catalog),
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
    let (mut threads, mut memory, mut row_cap) = (None, None, ROW_CAP);
    let mut cache = CACHE_BYTES;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--table" => tables.push(parse_table(&args.next().ok_or(USAGE)?)?),
            "--threads" => threads = Some(number(args.next(), "--threads")?),
            "--memory" => memory = Some(number(args.next(), "--memory")?),
            "--row-cap" => row_cap = number(args.next(), "--row-cap")?,
            "--cache" => cache = number(args.next(), "--cache")?,
            _ if arg.starts_with("--") || sql.is_some() => return Err(USAGE.into()),
            _ => sql = Some(arg),
        }
    }
    let sql = sql.filter(|_| !tables.is_empty()).ok_or(USAGE)?;
    let workers = match threads {
        Some(0) => return Err("--threads must be positive".into()),
        Some(threads) => threads,
        None => available_parallelism().map_or(1, |cores| cores.get()),
    };
    let memory = match memory {
        Some(memory) => memory,
        None => usable_memory()
            .map(|usable| budget_of(usable, 1))
            .ok_or("cannot read the machine's memory: give --memory")?,
    };
    let limits = Limits {
        workers,
        scans: scans(workers, memory),
        memory,
        row_cap,
    };
    Ok(Args {
        tables,
        sql,
        limits,
        cache,
    })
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
        S3::new(s3, CONNECTIONS),
        blocks,
    ))
}
