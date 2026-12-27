//! What clients of a server wait: `load URL CLIENTS SECONDS SQL...`. Each client asks one query
//! after another, in an order of its own, over one connection. Prints a line of JSON: queries a
//! second, those that failed, and milliseconds at the median and past it.

use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [url, clients, seconds, queries @ ..] = args.as_slice() else {
        panic!("usage: load URL CLIENTS SECONDS SQL...");
    };
    let clients: usize = clients.parse().expect("a number of clients");
    let time = Duration::from_secs_f64(seconds.parse().expect("a number of seconds"));
    let started = Instant::now();
    let client = |client: usize| {
        let agent = ureq::agent();
        let (mut times, mut failed) = (Vec::new(), 0);
        let mut next = client as u64 + 1;
        while started.elapsed() < time {
            next = next
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let sql = &queries[(next >> 33) as usize % queries.len()];
            let asked = Instant::now();
            let answer = agent
                .post(url)
                .send(sql)
                .and_then(|mut answer| answer.body_mut().read_to_string());
            match answer {
                Ok(_) => times.push(asked.elapsed().as_secs_f64() * 1000.0),
                _ => failed += 1,
            }
        }
        (times, failed)
    };
    let (mut times, mut failed) = (Vec::new(), 0);
    thread::scope(|scope| {
        let clients: Vec<_> = (0..clients)
            .map(|at| scope.spawn(move || client(at)))
            .collect();
        for client in clients {
            let (own, lost) = client.join().expect("a client");
            times.extend(own);
            failed += lost;
        }
    });
    times.sort_by(f64::total_cmp);
    let at = |part: f64| times.get((times.len() as f64 * part) as usize);
    let line = json!({
        "clients": clients, "answered": times.len(), "failed": failed,
        "a_second": times.len() as f64 / started.elapsed().as_secs_f64(),
        "p50": at(0.5), "p95": at(0.95), "p99": at(0.99), "most": times.last(),
    });
    println!("{line}");
}
