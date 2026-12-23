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
    let (way, sql) = (args[0].as_str(), args[1].as_str());
    let files = args[2..].iter().map(Into::into).collect();
    let (began, used) = (Instant::now(), usage().cpu);
    let hits = table("hits", files, []).unwrap();
    let (threads, limits) = limits(Some(4), None, 4).unwrap();
    let query = Query::open(&[hits], sql, limits).unwrap();
    let mut rows = 0;
    match way {
        "rows" => (query.rows(threads, &AtomicBool::new(false), |answer| {
            if let Answer::Rows(batch) = answer {
                rows += batch.rows;
            }
            Ok(())
        }))
        .unwrap(),
        _ => {
            for batch in query.record_batches(threads, Arc::default()).unwrap() {
                rows += batch.unwrap().num_rows();
            }
        }
    }
    let (wall, cpu) = (began.elapsed(), usage().cpu - used);
    assert_eq!(rows, 1_000_000);
    let ms = |time: std::time::Duration| time.as_secs_f64() * 1000.0;
    println!("{{\"wall ms\": {}, \"cpu ms\": {}}}", ms(wall), ms(cpu));
}
