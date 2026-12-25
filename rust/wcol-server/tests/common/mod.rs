//! A catalog and an S3 of files on disk, in this process, for tests and `examples/fake_lake.rs`.

#[allow(dead_code)] // Only the server's tests have one.
pub mod athena;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub const TOKEN: &str = "a-test-token";
const CHUNK: usize = 64 << 10;

/// What it serves, and how fast.
#[derive(Default)]
pub struct Lake {
    /// Files by their `s3://` paths.
    pub objects: BTreeMap<String, PathBuf>,
    /// Each table's metadata file, by its path in the catalog: `db/tables/events`.
    pub tables: Mutex<BTreeMap<String, String>>,
    /// The wait before an S3 answer's first byte.
    pub latency: Duration,
    /// The wait for each 64 KiB of an S3 answer.
    pub per_chunk: Duration,
    /// Connections taken, the catalog's included.
    pub connections: AtomicUsize,
    /// S3 requests yet to answer 503.
    pub failures: Mutex<u32>,
    /// S3 requests answered: each path and its range.
    pub asked: Mutex<Vec<(String, Option<String>)>>,
    /// What was written, by its path.
    pub written: Mutex<BTreeMap<String, String>>,
    /// Whether nothing may be written.
    pub read_only: bool,
}

pub fn serve(lake: Arc<Lake>, on: &str) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind(on)?;
    let address = listener.local_addr()?;
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let lake = Arc::clone(&lake);
            lake.connections.fetch_add(1, Ordering::Relaxed);
            // A client that goes away ends its connection, and no more.
            thread::spawn(move || drop(connection(&lake, stream)));
        }
    });
    Ok(address)
}

struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
}

fn connection(lake: &Lake, mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    while let Some(request) = request(&mut reader)? {
        if request.method == "PUT" {
            write(lake, &request, &mut reader, &mut stream)?;
            continue;
        }
        match request.path.strip_prefix("/catalog/v1/") {
            Some(path) => catalog(lake, path, &request, &mut stream)?,
            None => object(lake, &request, &mut stream)?,
        }
    }
    Ok(())
}

fn request(reader: &mut impl BufRead) -> io::Result<Option<Request>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut words = line.split(' ').map(str::to_owned);
    let method = words.next().unwrap_or_default();
    let path = words.next().unwrap_or_default();
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            return Ok(Some(Request {
                method,
                path,
                headers,
            }));
        };
        headers.insert(name.to_ascii_lowercase(), value.to_owned());
    }
}

fn answer(stream: &mut TcpStream, status: u16, extra: &str, length: u64) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status} -\r\ncontent-length: {length}\r\n{extra}\r\n"
    )
}

fn catalog(lake: &Lake, path: &str, request: &Request, to: &mut TcpStream) -> io::Result<()> {
    let path = path.split('?').next().unwrap_or_default();
    let (status, body) = if request.headers.get("authorization") != Some(&format!("Bearer {TOKEN}"))
    {
        (401, "{}".to_owned())
    } else if path == "config" {
        (
            200,
            r#"{"defaults": {}, "overrides": {"prefix": "p1"}}"#.to_owned(),
        )
    } else {
        let table = path
            .strip_prefix("p1/namespaces/")
            .and_then(|path| lake.tables.lock().unwrap().get(path).cloned());
        match table {
            Some(at) => (200, format!(r#"{{"metadata-location": "{at}"}}"#)),
            None => (404, "{}".to_owned()),
        }
    };
    answer(to, status, "", body.len() as u64)?;
    to.write_all(body.as_bytes())
}

/// `path` without its percent-encoding.
fn decoded(path: &str) -> String {
    let mut parts = path.split('%');
    let mut bytes = parts.next().unwrap_or_default().as_bytes().to_vec();
    for part in parts {
        let (hex, rest) = part.split_at(2);
        bytes.push(u8::from_str_radix(hex, 16).unwrap());
        bytes.extend(rest.as_bytes());
    }
    String::from_utf8(bytes).unwrap()
}

fn write(
    lake: &Lake,
    request: &Request,
    from: &mut impl Read,
    to: &mut TcpStream,
) -> io::Result<()> {
    let length: usize = request.headers["content-length"].parse().unwrap();
    let mut body = vec![0; length];
    from.read_exact(&mut body)?;
    if lake.read_only {
        return answer(to, 403, "", 0);
    }
    let path = format!("s3:/{}", decoded(&request.path));
    let text = String::from_utf8(body).unwrap();
    let mut written = lake.written.lock().unwrap();
    written.insert(path, text);
    answer(to, 200, "", 0)
}

fn object(lake: &Lake, request: &Request, to: &mut TcpStream) -> io::Result<()> {
    thread::sleep(lake.latency);
    let signed = |name: &str| {
        request
            .headers
            .get("authorization")
            .is_some_and(|it| it.contains(name))
    };
    let range = request.headers.get("range");
    if !signed("host;") || (range.is_some() && !signed(";range;")) {
        return answer(to, 403, "", 0);
    }
    {
        let mut failures = lake.failures.lock().unwrap();
        if *failures > 0 {
            *failures -= 1;
            return answer(to, 503, "", 0);
        }
    }
    let path = format!("s3:/{}", decoded(&request.path));
    let Some(file) = lake.objects.get(&path) else {
        return answer(to, 404, "", 0);
    };
    // A file here never changes, so its name is its version's.
    let etag = format!("{file:?}");
    if (request.headers.get("if-match")).is_some_and(|asked| *asked != etag) {
        return answer(to, 412, "", 0);
    }
    let mut file = File::open(file)?;
    let size = file.metadata()?.len();
    lake.asked.lock().unwrap().push((path, range.cloned()));
    let (from, end) = match range.and_then(|range| range.strip_prefix("bytes=")?.split_once('-')) {
        None => (0, size),
        Some(("", last)) => (size.saturating_sub(last.parse().unwrap()), size),
        Some((from, to)) => (
            from.parse().unwrap(),
            size.min(to.parse::<u64>().unwrap() + 1),
        ),
    };
    if from >= end {
        return answer(to, 416, "", 0);
    }
    match range {
        None => answer(to, 200, "", size)?,
        Some(_) => {
            let range = format!(
                "etag: {etag}\r\ncontent-range: bytes {from}-{}/{size}\r\n",
                end - 1
            );
            answer(to, 206, &range, end - from)?;
        }
    }
    file.seek(SeekFrom::Start(from))?;
    let mut file = file.take(end - from);
    let mut chunk = vec![0; CHUNK];
    loop {
        let read = file.read(&mut chunk)?;
        if read == 0 {
            return Ok(());
        }
        thread::sleep(lake.per_chunk);
        to.write_all(&chunk[..read])?;
    }
}
