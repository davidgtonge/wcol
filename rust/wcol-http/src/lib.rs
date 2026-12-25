//! A minimal HTTP/1.1 server with one thread per connection.
//!
//! A scan edge is a request that streams for seconds, so a server must never make one
//! connection wait for another. `tiny_http` queued new connections behind open ones: when a
//! reducer's 33 connections arrived at once, some waited until an earlier edge's connection
//! closed, about 5 s after that edge ended.
//!
//! It speaks what the container reducer and `wcol-server` need: request bodies with a length or
//! chunked, keep-alive, and replies that are text, JSON or a chunked stream, written from the
//! caller's own buffers.

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_HEADERS: usize = 32;
/// The read buffer of a connection, which a request body is read through.
const READ_BUFFER: usize = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Put,
    Post,
    Other,
}

pub struct Request<'a> {
    pub method: Method,
    /// Path and query, as sent.
    pub target: String,
    /// Names, in the case they were sent in, and values.
    pub headers: Vec<(String, String)>,
    pub body: &'a mut dyn Read,
}

impl Request<'_> {
    /// The value of the header `name`, in any case.
    pub fn header(&self, name: &str) -> Option<&str> {
        find(&self.headers, name)
    }
}

fn find<'h>(headers: &'h [(String, String)], name: &str) -> Option<&'h str> {
    let mut named = (headers.iter()).filter(|(other, _)| other.eq_ignore_ascii_case(name));
    named.next().map(|(_, value)| value.as_str())
}

pub enum Reply {
    Text(u16, String),
    /// Its status, headers of its own, and its body.
    Json(u16, Vec<(&'static str, String)>, String),
    Stream(Writes),
}

/// A streamed reply's body: sent chunked as the closure writes it, each write one chunk sent
/// as it is written; the reply ends when the closure returns.
pub type Writes = Box<dyn FnOnce(&mut dyn Write) -> io::Result<()> + Send>;

/// What the connections to a server may take of it.
#[derive(Clone, Copy, Debug)]
pub struct Connections {
    /// The most open at once. One more is answered 503 and closed.
    pub most: usize,
    /// How long one may neither send nor take a byte; `None` for ever.
    pub idle: Option<Duration>,
}

/// Serve `handler` on `listener`, each connection on its own thread, for as long as the process
/// lives.
pub fn serve<F>(listener: &TcpListener, connections: Connections, handler: F)
where
    F: Fn(Request<'_>) -> Reply + Send + Sync + 'static,
{
    // Each connection's thread holds one, and this one more.
    let handler = Arc::new(handler);
    for stream in listener.incoming().flatten() {
        if Arc::strong_count(&handler) > connections.most {
            let full = Reply::Text(503, "too many connections".into());
            let _ = write_reply(&mut &stream, full);
            continue;
        }
        let handler = Arc::clone(&handler);
        // Where the OS has no thread left the connection closes, and the server goes on.
        let _ = thread::Builder::new().spawn(move || {
            let _ = connection(&stream, connections.idle, &*handler);
        });
    }
}

/// Requests on one keep-alive connection, in order.
fn connection(
    stream: &TcpStream,
    idle: Option<Duration>,
    handler: &dyn Fn(Request<'_>) -> Reply,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(idle)?;
    stream.set_write_timeout(idle)?;
    let mut writer = BufWriter::new(stream);
    let mut reader = BufReader::with_capacity(READ_BUFFER, stream);
    while let Some(head) = read_head(&mut reader)? {
        let head = Head::parse(&head)?;
        if head.expect_continue {
            writer.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
            writer.flush()?;
        }
        let reply = {
            let mut body: Box<dyn Read + '_> = if head.chunked {
                Box::new(Chunked {
                    inner: &mut reader,
                    left: 0,
                    done: false,
                })
            } else {
                Box::new((&mut reader).take(head.length))
            };
            let reply = handler(Request {
                method: head.method,
                target: head.target,
                headers: head.headers,
                body: &mut *body,
            });
            // The next request starts after this body, whatever the handler read.
            io::copy(&mut body, &mut io::sink())?;
            reply
        };
        write_reply(&mut writer, reply)?;
        if head.close {
            break;
        }
    }
    Ok(())
}

/// What a server needs from a request head.
struct Head {
    method: Method,
    target: String,
    headers: Vec<(String, String)>,
    length: u64,
    chunked: bool,
    close: bool,
    expect_continue: bool,
}

impl Head {
    fn parse(bytes: &[u8]) -> io::Result<Self> {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        match request.parse(bytes).map_err(|e| invalid(&e.to_string()))? {
            httparse::Status::Complete(_) => {}
            httparse::Status::Partial => return Err(invalid("incomplete request head")),
        }
        let headers: Vec<(String, String)> = (request.headers.iter())
            .map(|header| {
                let value = String::from_utf8_lossy(header.value);
                (header.name.to_owned(), value.trim().to_owned())
            })
            .collect();
        let header = |name: &str| find(&headers, name).map(str::to_ascii_lowercase);
        Ok(Self {
            method: match request.method {
                Some("GET") => Method::Get,
                Some("PUT") => Method::Put,
                Some("POST") => Method::Post,
                _ => Method::Other,
            },
            target: request.path.unwrap_or("/").to_string(),
            length: match header("content-length") {
                Some(value) => value
                    .parse()
                    .map_err(|_| invalid("unparsable Content-Length"))?,
                None => 0,
            },
            chunked: header("transfer-encoding").is_some_and(|v| v.contains("chunked")),
            close: header("connection").is_some_and(|v| v == "close"),
            expect_continue: header("expect").is_some_and(|v| v == "100-continue"),
            headers,
        })
    }
}

/// The request head through its blank line, or `None` if the connection closed between requests.
fn read_head(reader: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut head = Vec::new();
    loop {
        // Bounded before reading: a line with no newline must not grow `head` without limit.
        let room = (MAX_HEAD_BYTES + 1).saturating_sub(head.len()) as u64;
        if reader.by_ref().take(room).read_until(b'\n', &mut head)? == 0 {
            return if head.is_empty() {
                Ok(None)
            } else {
                Err(invalid("connection closed mid-head"))
            };
        }
        if head == b"\r\n" {
            head.clear(); // a stray blank line between requests
        } else if head.ends_with(b"\r\n\r\n") {
            return Ok(Some(head));
        } else if head.len() > MAX_HEAD_BYTES {
            return Err(invalid("request head too large"));
        }
    }
}

/// A chunked request body, read through to its last chunk and trailers.
struct Chunked<R> {
    inner: R,
    left: u64,
    done: bool,
}

impl<R: BufRead> Read for Chunked<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.done || buf.is_empty() {
            return Ok(0);
        }
        if self.left == 0 {
            let mut line = String::new();
            self.inner.read_line(&mut line)?;
            let size = line.split(';').next().unwrap_or("").trim();
            self.left = u64::from_str_radix(size, 16).map_err(|_| invalid("bad chunk size"))?;
            if self.left == 0 {
                // Trailers, if any, end with a blank line.
                loop {
                    line.clear();
                    if self.inner.read_line(&mut line)? == 0 || line.trim().is_empty() {
                        break;
                    }
                }
                self.done = true;
                return Ok(0);
            }
        }
        let max = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let n = self.inner.read(&mut buf[..max])?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.left -= n as u64;
        if self.left == 0 {
            let mut crlf = [0u8; 2];
            self.inner.read_exact(&mut crlf)?;
        }
        Ok(n)
    }
}

fn write_reply(writer: &mut impl Write, reply: Reply) -> io::Result<()> {
    match reply {
        Reply::Text(code, body) => write_body(writer, code, "text/plain", &[], &body)?,
        Reply::Json(code, headers, body) => {
            write_body(writer, code, "application/json", &headers, &body)?;
        }
        Reply::Stream(source) => {
            writer.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")?;
            writer.flush()?;
            source(&mut ChunkedWriter(&mut *writer))?;
            writer.write_all(b"0\r\n\r\n")?;
        }
    }
    writer.flush()
}

fn write_body(
    writer: &mut impl Write,
    code: u16,
    kind: &str,
    headers: &[(&str, String)],
    body: &str,
) -> io::Result<()> {
    let reason = if code < 400 { "OK" } else { "Error" };
    let length = body.len();
    write!(
        writer,
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {kind}\r\nContent-Length: {length}\r\n"
    )?;
    for (name, value) in headers {
        write!(writer, "{name}: {value}\r\n")?;
    }
    write!(writer, "\r\n{body}")
}

/// A chunked reply's body: each write is one chunk, sent from the caller's bytes.
struct ChunkedWriter<W>(W);

impl<W: Write> Write for ChunkedWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        write!(self.0, "{:x}\r\n", buf.len())?;
        self.0.write_all(buf)?;
        self.0.write_all(b"\r\n")?;
        self.0.flush()?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_without_newlines_stops_at_the_limit() {
        let bytes = vec![b'a'; MAX_HEAD_BYTES * 4];
        let mut reader = BufReader::new(&bytes[..]);
        let err = read_head(&mut reader).unwrap_err();
        assert_eq!(err.to_string(), "request head too large");
    }

    #[test]
    fn an_unparsable_content_length_is_rejected() {
        let head = b"PUT /input/0 HTTP/1.1\r\nContent-Length: ten\r\n\r\n";
        assert!(Head::parse(head).is_err());
        let head = b"PUT /input/0 HTTP/1.1\r\nContent-Length: 10\r\n\r\n";
        assert_eq!(Head::parse(head).unwrap().length, 10);
    }
}
