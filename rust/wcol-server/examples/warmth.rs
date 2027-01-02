//! How long queries take as more is kept: `warmth LAKE RUNS NAME=SQL...`, where `LAKE` is what
//! `fake_lake` printed, and the SQL reads table `hits`, its `db.hits`. A line of JSON for each
//! query has its answer and the median milliseconds of
//!
//! - `cold`: nothing kept;
//! - `new`: the table's metadata and footers in memory, and none of its rows;
//! - `ssd`: its blocks on disk, and out of the page cache (`resident` says how many pages were not);
//! - `ram`: its blocks in the page cache.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::time::Instant;

use serde_json::{json, Value};
use wcol_cache::Blocks;
use wcol_data::stop::Until;
use wcol_host::file_at::temp_file;
use wcol_lake::catalog::{self, Catalog, Rest};
use wcol_lake::Lake;
use wcol_plan::plan::job::IcebergName;
use wcol_remote::config::{Config, Credentials};
use wcol_remote::s3::S3;
use wcol_server::query::{Limits, Opened};
use wcol_tables::engine::Engine;
use wcol_tables::lake;
use wcol_tables::remote::{CacheFile, Remote, STORE_REQUESTS};
use wcol_tables::tables::Table;

const WORKERS: usize = 4;
const MEMORY: u64 = 4 << 30;
const CACHE: u64 = 1 << 30;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [address, runs, queries @ ..] = args.as_slice() else {
        panic!("usage: warmth LAKE RUNS NAME=SQL...");
    };
    let runs: usize = runs.parse().expect("a number of runs");
    for query in queries {
        let (name, sql) = query.split_once('=').expect("NAME=SQL");
        let mut times = [const { Vec::new() }; 4];
        let mut answers = Vec::new();
        let (mut resident, mut cold_mib) = (0, 0.0);
        for _ in 0..runs {
            let (engine, _) = open(address);
            let mut run = |engine: &Engine, at: usize| {
                let started = Instant::now();
                answers.push(ask(engine, sql));
                times[at].push(started.elapsed().as_secs_f64() * 1000.0);
            };
            run(&engine, 0);
            cold_mib =
                engine.lake().expect("its lake").s3().usage().bytes as f64 / f64::from(1 << 20);

            let (engine, file) = open(address);
            // What it reads is in the metadata and footers.
            ask(&engine, "SELECT COUNT(*) FROM hits");
            run(&engine, 1);
            resident += evict(&file).expect("evict the cache's file");
            run(&engine, 2);
            run(&engine, 3);
        }
        let same = answers.iter().all(|answer| *answer == answers[0]);
        let [cold, new, ssd, ram] = times.map(median);
        let line = json!({
            "name": name, "cold": cold, "new": new, "ssd": ssd, "ram": ram, "same": same,
            "resident": resident, "mib": cold_mib, "rows": answers[0],
        });
        println!("{line}");
    }
}

fn median(mut times: Vec<f64>) -> f64 {
    times.sort_by(f64::total_cmp);
    times[times.len() / 2]
}

fn ask(engine: &Engine, sql: &str) -> Value {
    let hits = Table::Iceberg {
        name: "hits".into(),
        of: IcebergName {
            catalog: String::new(),
            namespace: vec!["db".into()],
            table: "hits".into(),
        },
    };
    let limits = Limits {
        workers: WORKERS,
        memory: MEMORY,
        row_cap: 0,
        answer: u64::MAX,
        ahead: CACHE / 2,
    };
    let answer = (engine.locate(&hits, None, &Until::Never))
        .and_then(|hits| Opened::new(engine, &[hits], sql.into(), limits, &Until::Never))
        .and_then(|query| query.plan()?.run(WORKERS, &Until::Never))
        .expect(sql)
        .expect("an answer of any size");
    let mut answer: Value = serde_json::from_str(&answer.json).expect("JSON");
    answer["rows"].take()
}

/// A lake that has kept nothing, and the file of its blocks.
fn open(address: &str) -> (Engine, File) {
    let file = temp_file().expect("a file for the cache");
    let blocks =
        Blocks::new(CacheFile(file.try_clone().expect("its handle")), CACHE).expect("a cache");
    let catalog = Catalog::Rest(Rest::new(catalog::Config {
        uri: format!("http://{address}/catalog"),
        warehouse: None,
        token: Some("a-test-token".into()),
    }));
    let config = Config {
        endpoint: format!("http://{address}"),
        service: "s3",
        region: "auto".into(),
        identity: Some(
            Credentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }
            .into(),
        ),
    };
    let lake = Lake::new(catalog, S3::new(config, STORE_REQUESTS));
    let remote = Some(Remote::new(Some(lake::Lake::new(lake)), blocks));
    (Engine { remote }, file)
}

/// Write `file` to disk and drop it from the page cache; the pages still there.
fn evict(file: &File) -> io::Result<usize> {
    file.sync_all()?;
    let length = file.metadata()?.len() as usize;
    let fd = file.as_raw_fd();
    #[cfg(target_os = "linux")]
    // SAFETY: `fd` is open; the call reads no memory of ours.
    unsafe {
        libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED);
    }
    // SAFETY: a new shared mapping of a file this process alone has, `length` long, which nothing
    // reads through; it is unmapped before the return.
    unsafe {
        let at = libc::mmap(
            std::ptr::null_mut(),
            length,
            libc::PROT_READ,
            libc::MAP_SHARED,
            fd,
            0,
        );
        if at == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        libc::msync(at, length, libc::MS_SYNC | libc::MS_INVALIDATE);
        let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
        let mut there = vec![0u8; length.div_ceil(page)];
        let asked = libc::mincore(at, length, there.as_mut_ptr().cast());
        libc::munmap(at, length);
        if asked != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(there.iter().filter(|page| **page & 1 != 0).count())
    }
}
