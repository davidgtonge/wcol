//! The scanner under simulated I/O: throughput against read latency and window size.
//!
//! The clock is virtual. Each read takes `latency + len / BANDWIDTH`, and reads in flight run
//! at once, independently. Decoding is single-threaded: each step costs the real time it took.
//! When the scan waits, the clock moves to the next completion. Reads are of up to 2 MiB,
//! bridging gaps of up to 128 KiB, as the planner's fetch plan; read-ahead may hold
//! `window - 1` buffers.
//!
//! ```text
//! cargo run --release --example latency --config 'profile.release.lto="fat"' \
//!     --config 'profile.release.codegen-units=1' [-- file.parquet]
//! ```

#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use support::{mib, Sizing};
use wcol_parquet::footer::Footer;
use wcol_parquet::schedule::Op;
use wcol_parquet::{Action, Config, Event, Fusion, Scanner};

/// Each read's transfer rate once it starts: an assumption, not a measurement.
const BANDWIDTH: f64 = 100e6;
/// A ranged R2 GET measured about 170 ms (`docs/scanner.md`).
const LATENCIES_MS: [f64; 3] = [0.0, 50.0, 170.0];
const WINDOWS: [usize; 5] = [1, 2, 4, 8, 16];
/// Row groups queued at once: how far ahead of decoding the scan can read.
const QUEUED: [usize; 2] = [2, 16];
/// The narrow scan: a few columns of different kinds, as a typical query reads.
const NARROW: [&str; 3] = ["CounterID", "EventDate", "URL"];

/// What a simulated scan took.
#[derive(Default)]
struct Run {
    /// Virtual time, end to end.
    elapsed: f64,
    /// Time spent decoding, in steps.
    decoding: f64,
    reads: usize,
    read_bytes: u64,
    drops: u64,
}

/// Scan with `config` through the simulated host, with `latency` seconds a read.
fn simulate(bytes: &[u8], footer: &Footer, config: Config, latency: f64) -> Run {
    let row_groups = footer.row_groups.len();
    let mut scanner = Scanner::new(footer.clone(), config, Fusion::default()).unwrap();
    let mut run = Run::default();
    let mut clock = 0.0;
    // Reads in flight, each with when it completes.
    let mut flights: Vec<(f64, Op)> = Vec::new();
    let (mut given, mut answer, mut answering) = (0, [0usize; 64], None);
    let mut event = Event::Poll;
    loop {
        let start = Instant::now();
        let action = scanner.step(event);
        let took = start.elapsed().as_secs_f64();
        clock += took;
        run.decoding += took;
        match action {
            Action::Read { op, offset, len } => {
                let buf = scanner.read_buffer(op).expect("a read just asked for");
                buf.copy_from_slice(&bytes[offset as usize..][..len]);
                flights.push((clock + latency + len as f64 / BANDWIDTH, op));
                run.reads += 1;
                run.read_bytes += len as u64;
            }
            Action::Batch(batch) => {
                black_box(batch.rows);
            }
            Action::NeedRowGroups { room } => {
                let n = room.min(answer.len()).min(row_groups - given);
                for (k, slot) in answer[..n].iter_mut().enumerate() {
                    *slot = given + k;
                }
                given += n;
                answering = Some(n);
            }
            Action::Wait => {
                let next = flights.iter().map(|f| f.0).fold(f64::INFINITY, f64::min);
                assert!(next.is_finite(), "the scan waits on nothing");
                clock = clock.max(next);
            }
            Action::Done => {
                run.elapsed = clock;
                run.drops = scanner.drops();
                return run;
            }
            other @ (Action::NeedRoom(_) | Action::Failed(_)) => panic!("{other:?}"),
        }
        // A completion that is due first, then an answer about row groups.
        let due = flights.iter().enumerate().filter(|(_, f)| f.0 <= clock);
        event = match due.min_by(|a, b| a.1 .0.total_cmp(&b.1 .0)).map(|(i, _)| i) {
            Some(i) => Event::Done(flights.swap_remove(i).1),
            None => match answering.take() {
                Some(0) => Event::NoMoreRowGroups,
                Some(n) => Event::RowGroups(&answer[..n]),
                None => Event::Poll,
            },
        };
    }
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(support::hits);
    let (bytes, footer) = support::read(&path);
    let rows = footer.rows() as f64;
    let all: Vec<usize> = (0..footer.leaves().len()).collect();
    let mut narrow: Vec<usize> = NARROW
        .iter()
        .filter_map(|name| footer.leaves().iter().position(|c| &c.name == name))
        .collect();
    narrow.sort();
    if narrow.is_empty() {
        narrow.push(0);
    }
    println!(
        "{}: {} rows; reads of up to {} MiB at {:.0} MB/s each, bridging {} KiB gaps; \
         budgets from the footer",
        path.display(),
        footer.rows(),
        support::READ_BYTES >> 20,
        BANDWIDTH / 1e6,
        support::GAP_BYTES >> 10,
    );
    let names: Vec<&str> = narrow
        .iter()
        .map(|&c| footer.leaves()[c].name.as_str())
        .collect();
    for (scan, columns) in [("every column", all), (&*names.join(", "), narrow)] {
        let budgets = support::budgets(&bytes, &footer, &columns, Sizing::Footer);
        println!();
        println!("{scan}:");
        println!(
            "{:>10} {:>6} {:>6} {:>10} {:>9} {:>9} {:>7} {:>9} {:>6}",
            "latency ms",
            "window",
            "queued",
            "elapsed ms",
            "Mrows/s",
            "decode ms",
            "busy",
            "reads",
            "drops"
        );
        for latency in LATENCIES_MS {
            for (window, queued) in WINDOWS.iter().flat_map(|&w| QUEUED.map(|q| (w, q))) {
                let config = Config {
                    queued_row_groups: queued,
                    ..support::config(&footer, &columns, budgets, window)
                };
                let run = simulate(&bytes, &footer, config, latency / 1e3);
                println!(
                    "{latency:>10.0} {window:>6} {queued:>6} {:>10.1} {:>9.1} {:>9.1} {:>6.0}% {:>9} {:>6}",
                    run.elapsed * 1e3,
                    rows / run.elapsed / 1e6,
                    run.decoding * 1e3,
                    100.0 * run.decoding / run.elapsed,
                    format!("{} ({:.0} MiB)", run.reads, mib(run.read_bytes as usize)),
                    run.drops,
                );
            }
        }
    }
}
