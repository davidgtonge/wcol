//! Serve the files of a folder over HTTP, whole or by ranges, as S3 or a web server does: to try
//! remote files without either, and for CI, which reads them from another container.
//!
//!     cargo run -p wcol-remote --example serve_files -- FOLDER ADDRESS [DELAY_MS] [MIB_A_SECOND]
//!
//! Each answer waits `DELAY_MS` before it starts, as a distant server's does, and then takes as
//! long as `MIB_A_SECOND` allows each connection. A path is one of S3's, `/BUCKET/KEY`, or a URL's:
//! both name `FOLDER/BUCKET/KEY`. How many requests it answered and their bytes go to `GET /asked`,
//! which starts the count again.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "../tests/server/mod.rs"]
mod server;
use server::{serve, Reply, Request};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [folder, on, more @ ..] = args.as_slice() else {
        panic!("usage: serve_files FOLDER ADDRESS [DELAY_MS] [MIB_A_SECOND]");
    };
    let number = |at: usize| {
        more.get(at)
            .map(|text| text.parse::<u64>().expect("a number"))
    };
    let delay = Duration::from_millis(number(0).unwrap_or(0));
    let second = number(1).map(|mib| mib << 20);
    let folder = PathBuf::from(folder);
    let (requests, bytes) = (AtomicU64::new(0), AtomicU64::new(0));
    let address = serve(on, move |request| {
        if request.path == "/asked" {
            let count = |of: &AtomicU64| of.swap(0, Ordering::Relaxed);
            let body = format!("{} {}\n", count(&requests), count(&bytes));
            return Reply {
                body: body.into(),
                ..Reply::status(200)
            };
        }
        let reply = file(&folder, request).unwrap_or_else(|| Reply::status(404));
        let length = reply.body.len() as u64;
        requests.fetch_add(1, Ordering::Relaxed);
        bytes.fetch_add(length, Ordering::Relaxed);
        let sending = second.map_or(0.0, |second| length as f64 / second as f64);
        thread::sleep(delay + Duration::from_secs_f64(sending));
        reply
    });
    println!("http://{}", address.expect("listen"));
    loop {
        thread::park();
    }
}

/// The part of a file in `folder` that `request` asks for, if there is such a file.
fn file(folder: &Path, request: &Request) -> Option<Reply> {
    let path = request.path.split('?').next()?.trim_start_matches('/');
    let path = path.replace("%3D", "=").replace("%20", " ");
    if path.split('/').any(|part| part == "..") {
        return None;
    }
    let mut file = File::open(folder.join(path)).ok()?;
    let about = file.metadata().ok().filter(|about| about.is_file())?;
    let read = |part: Range<u64>| {
        let mut bytes = vec![0; (part.end - part.start) as usize];
        file.seek(SeekFrom::Start(part.start)).expect("seek");
        file.read_exact(&mut bytes).expect("read");
        bytes
    };
    let etag = format!("\"{:x}\"", about.len());
    Some(Reply::file(request, about.len(), &etag, read))
}
