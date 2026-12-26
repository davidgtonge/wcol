//! An HTTP server in this process, which answers as a test says: for this crate's tests, those of
//! `wcol`, and `examples/serve_files.rs`.

#![allow(dead_code, reason = "each of them uses a part of it")]

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ops::Range;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

pub struct Request {
    /// As it was sent, with its query.
    pub path: String,
    /// By their lowercase names.
    pub headers: BTreeMap<String, String>,
    pub method: String,
    pub body: Vec<u8>,
}

pub struct Reply {
    pub status: u16,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
    /// What it says its length is, if that is not its body's: the client waits for the rest.
    pub length: Option<u64>,
    /// Whether the connection ends with it.
    pub close: bool,
    pub pace: Pace,
}

/// How a body is sent.
#[derive(Clone, Copy)]
pub enum Pace {
    AtOnce,
    /// In pieces of so many bytes, with such a pause after each.
    Pieces(usize, Duration),
}

/// Answer the requests that come to `on` with `reply`, on a thread for each connection, until the
/// process ends.
pub fn serve(
    on: &str,
    reply: impl Fn(&Request) -> Reply + Send + Sync + 'static,
) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind(on)?;
    let address = listener.local_addr()?;
    let reply = Arc::new(reply);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let reply = Arc::clone(&reply);
            // A client that goes away ends its connection, and no more.
            thread::spawn(move || drop(connection(&*reply, stream)));
        }
    });
    Ok(address)
}

fn connection(reply: &dyn Fn(&Request) -> Reply, mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    while let Some(request) = request(&mut reader)? {
        let reply = reply(&request);
        let length = reply.length.unwrap_or(reply.body.len() as u64);
        let mut head = format!(
            "HTTP/1.1 {} -\r\ncontent-length: {length}\r\n",
            reply.status
        );
        for (name, value) in &reply.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        stream.write_all((head + "\r\n").as_bytes())?;
        match reply.pace {
            Pace::AtOnce => stream.write_all(&reply.body)?,
            Pace::Pieces(bytes, pause) => {
                for piece in reply.body.chunks(bytes) {
                    stream.write_all(piece)?;
                    thread::sleep(pause);
                }
            }
        }
        if reply.close {
            break;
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
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            let length = headers.get("content-length");
            let mut body = vec![0; length.map_or(0, |length| length.parse().unwrap())];
            reader.read_exact(&mut body)?;
            return Ok(Some(Request {
                path,
                headers,
                method,
                body,
            }));
        };
        headers.insert(name.to_ascii_lowercase(), value.to_owned());
    }
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

impl Reply {
    pub fn status(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
            length: None,
            close: false,
            pace: Pace::AtOnce,
        }
    }

    pub fn with(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }

    /// The part of a file of `size` bytes, version `etag`, that `request` asks for, by `read`: as
    /// S3 answers.
    pub fn file(
        request: &Request,
        size: u64,
        etag: &str,
        read: impl FnOnce(Range<u64>) -> Vec<u8>,
    ) -> Self {
        if request
            .header("if-match")
            .is_some_and(|asked| asked != etag)
        {
            return Self::status(412);
        }
        let range = request.header("range");
        let part = match range.and_then(|range| range.strip_prefix("bytes=")?.split_once('-')) {
            None => 0..size,
            Some(("", last)) => size.saturating_sub(last.parse().unwrap())..size,
            Some((from, to)) => from.parse().unwrap()..size.min(to.parse::<u64>().unwrap() + 1),
        };
        if part.is_empty() {
            return Self::status(416).with("content-range", format!("bytes */{size}"));
        }
        let reply = match range {
            None => Self::status(200),
            Some(_) => {
                let given = format!("bytes {}-{}/{size}", part.start, part.end - 1);
                Self::status(206).with("content-range", given)
            }
        };
        Self {
            body: read(part),
            ..reply.with("etag", etag)
        }
    }

    /// As [`Self::file`], of a file that is `bytes`.
    pub fn bytes(request: &Request, bytes: &[u8], etag: &str) -> Self {
        let read = |part: Range<u64>| bytes[part.start as usize..part.end as usize].to_vec();
        Self::file(request, bytes.len() as u64, etag, read)
    }
}
