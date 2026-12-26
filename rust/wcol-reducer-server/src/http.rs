//! A minimal HTTP/1.1 server with one thread per connection, up to a limit its caller gives.
//!
//! A scan edge is a request that streams for seconds, so a server must never make one
//! connection wait for another. `tiny_http` queued new connections behind open ones: when a
//! reducer's 33 connections arrived at once, some waited until an earlier edge's connection
//! closed, about 5 s after that edge ended.
//!
//! It speaks what the reducer's one client (its Durable Object) sends: request bodies with a
//! length or chunked, keep-alive, and replies that are short text or a chunked stream, written
//! from the caller's own buffers.

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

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
    pub body: &'a mut dyn Read,
}

pub enum Reply {
    Text(u16, String),
    Stream(Writes),
}

/// A streamed reply's body: sent chunked as the closure writes it, each write one chunk sent
/// as it is written; the reply ends when the closure returns.
pub type Writes = Box<dyn FnOnce(&mut dyn Write) -> io::Result<()> + Send>;

/// Serve `handler` on `addr`, each connection on its own thread, at most `limit` at once.
pub fn serve<F>(addr: &str, limit: usize, handler: F) -> io::Result<()>
where
    F: Fn(Request<'_>) -> Reply + Send + Sync + 'static,
{
    serve_on(&TcpListener::bind(addr)?, limit, handler);
    Ok(())
}

/// Serve `handler` on `listener`'s connections, at most `limit` at once: one past them is
/// answered 503 and closed, with no thread. A connection that fails is logged, to standard
/// error, and the others go on.
fn serve_on<F>(listener: &TcpListener, limit: usize, handler: F)
where
    F: Fn(Request<'_>) -> Reply + Send + Sync + 'static,
{
    let handler = Arc::new(handler);
    let open = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => stream,
            Err(why) => {
                eprintln!("accepting a connection: {why}");
                continue;
            }
        };
        // Only this thread adds, so the count never passes the limit.
        if open.load(Ordering::Acquire) >= limit {
            let busy = Reply::Text(503, format!("more than {limit} connections"));
            if let Err(why) = write_reply(&mut BufWriter::new(stream), busy) {
                eprintln!("refusing a connection: {why}");
            }
            continue;
        }
        open.fetch_add(1, Ordering::AcqRel);
        let (handler, served) = (Arc::clone(&handler), Open(Arc::clone(&open)));
        let serve = move || {
            let _served = served;
            if let Err(why) = connection(stream, &*handler) {
                eprintln!("connection: {why}");
            }
        };
        if let Err(why) = thread::Builder::new().spawn(serve) {
            eprintln!("starting a connection's thread: {why}");
        }
    }
}

/// A connection that counts as open until this is dropped, with its thread or instead of it.
struct Open(Arc<AtomicUsize>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Requests on one keep-alive connection, in order.
fn connection(stream: TcpStream, handler: &dyn Fn(Request<'_>) -> Reply) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut writer = BufWriter::new(stream.try_clone()?);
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

/// What the reducer needs from a request head.
struct Head {
    method: Method,
    target: String,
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
        let header = |name: &str| {
            request
                .headers
                .iter()
                .find(|h| h.name.eq_ignore_ascii_case(name))
                .map(|h| String::from_utf8_lossy(h.value).trim().to_ascii_lowercase())
        };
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
            read_line(&mut self.inner, &mut line)?;
            let size = line.split(';').next().unwrap_or("").trim();
            self.left = u64::from_str_radix(size, 16).map_err(|_| invalid("bad chunk size"))?;
            if self.left == 0 {
                // Trailers, if any, end with a blank line.
                loop {
                    line.clear();
                    if read_line(&mut self.inner, &mut line)? == 0 || line.trim().is_empty() {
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

/// The most bytes of a chunk's size line or of a trailer: either is a few.
const MAX_CHUNK_LINE_BYTES: usize = 4096;

/// Read a line of a chunked body into `line`. Bounded before reading, as the head is: a line
/// with no newline must not grow `line` without limit.
fn read_line(reader: &mut impl BufRead, line: &mut String) -> io::Result<usize> {
    let read = reader
        .take(MAX_CHUNK_LINE_BYTES as u64 + 1)
        .read_line(line)?;
    if read > MAX_CHUNK_LINE_BYTES {
        return Err(invalid("chunk line too large"));
    }
    Ok(read)
}

fn write_reply(writer: &mut impl Write, reply: Reply) -> io::Result<()> {
    match reply {
        Reply::Text(code, body) => {
            write!(
                writer,
                "HTTP/1.1 {code} {}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{body}",
                if code < 400 { "OK" } else { "Error" },
                body.len()
            )?;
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
    fn a_chunk_line_without_newlines_stops_at_the_limit() {
        let chunked = |bytes| Chunked {
            inner: BufReader::new(bytes),
            left: 0,
            done: false,
        };
        let size = vec![b'1'; MAX_CHUNK_LINE_BYTES * 4];
        let mut trailer = b"0\r\n".to_vec();
        trailer.extend_from_slice(&vec![b'x'; MAX_CHUNK_LINE_BYTES * 4]);
        for endless in [&size, &trailer] {
            let err = chunked(&endless[..]).read(&mut [0; 8]).unwrap_err();
            assert_eq!(err.to_string(), "chunk line too large");
        }
        let mut body = Vec::new();
        let whole = &b"3;ext=1\r\nabc\r\n0\r\ntrailer: 1\r\n\r\n"[..];
        chunked(whole).read_to_end(&mut body).unwrap();
        assert_eq!(body, b"abc");
    }

    /// One request on a connection of its own to `addr`, and its reply's first line.
    fn ask(addr: std::net::SocketAddr) -> (TcpStream, String) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(b"GET /health HTTP/1.1\r\n\r\n").unwrap();
        let mut line = String::new();
        BufReader::new(stream.try_clone().unwrap())
            .read_line(&mut line)
            .unwrap();
        (stream, line)
    }

    #[test]
    fn a_connection_past_the_limit_is_answered_busy_and_not_served() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || serve_on(&listener, 1, |_| Reply::Text(200, "ok".into())));
        let (kept, first) = ask(addr);
        assert_eq!(first, "HTTP/1.1 200 OK\r\n");
        // The first is kept alive, so it is still open.
        assert_eq!(ask(addr).1, "HTTP/1.1 503 Error\r\n");
        drop(kept);
        // Its thread ends a moment after it closes: then there is room again.
        while ask(addr).1 != "HTTP/1.1 200 OK\r\n" {
            thread::yield_now();
        }
    }

    #[test]
    fn an_unparsable_content_length_is_rejected() {
        let head = b"PUT /input/0 HTTP/1.1\r\nContent-Length: ten\r\n\r\n";
        assert!(Head::parse(head).is_err());
        let head = b"PUT /input/0 HTTP/1.1\r\nContent-Length: 10\r\n\r\n";
        assert_eq!(Head::parse(head).unwrap().length, 10);
    }
}
