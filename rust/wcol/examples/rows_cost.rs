//! For one measurement: a query read as the engine's own rows, or as record batches, in Rust.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Instant;

use wcol::package::{limits, table};
use wcol::query::{Answer, Query};
use wcol::usage::usage;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let read = |sql: &str| rows(&args[0], sql, &args[2..]);
    // As the Python ways do before their clock starts.
    assert_eq!(read("SELECT COUNT(*) FROM hits"), 1);
    let (began, used) = (Instant::now(), usage().cpu);
    assert_eq!(read(&args[1]), 1_000_000);
    let (wall, cpu) = (began.elapsed(), usage().cpu - used);
    let ms = |time: std::time::Duration| time.as_secs_f64() * 1000.0;
    println!("{{\"wall ms\": {}, \"cpu ms\": {}}}", ms(wall), ms(cpu));
}

fn rows(way: &str, sql: &str, files: &[String]) -> usize {
    let hits = table("hits", files.iter().map(Into::into).collect(), []).unwrap();
    let (threads, limits) = limits(Some(4), None, 4).unwrap();
    let query = Query::open(&[hits], sql, limits).unwrap();
    if way == "batches" {
        let batches = query.record_batches(threads, Arc::default()).unwrap();
        return batches.map(|batch| batch.unwrap().num_rows()).sum();
    }
    let mut rows = 0;
    let count = |answer| {
        if let Answer::Rows(batch) = answer {
            rows += batch.rows;
        }
        Ok(())
    };
    query.rows(threads, &AtomicBool::new(false), count).unwrap();
    rows
}
