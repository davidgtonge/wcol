//! A minimal HTTP/1.1 server with one thread per connection, up to a limit its caller gives.
//!
//! A scan edge is a request that streams for seconds, so a server must never make one
//! connection wait for another. `tiny_http` queued new connections behind open ones: when a
//! reducer's 33 connections arrived at once, some waited until an earlier edge's connection
//! closed, about 5 s after that edge ended.
//!
//! It speaks what the container reducer and `wcol-server` need: request bodies with a length or
//! chunked, keep-alive, and replies that are text, JSON or a chunked stream, written from the
//! caller's own buffers.

#![warn(clippy::unwrap_used)]

use std::cell::Cell;
use std::io::{self, BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_HEADERS: usize = 32;
/// The read buffer of a connection, which a request body is read through.
const READ_BUFFER: usize = 64 * 1024;
/// How long a connection that is to be closed is read on, unheard: one closed before all that its
/// client sends has come is reset, and the client may lose the reply.
const LINGER: Duration = Duration::from_secs(2);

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
    /// Whether whoever sent it has closed the connection, or the half of it that it sends on, which
    /// looks the same from here. For once its body is read.
    pub is_gone: &'a (dyn Fn() -> bool + Sync),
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
    Json(u16, Vec<(&'static str, String)>, Body),
    Stream(Writes),
}

/// Text, and whatever is to be held until it is sent.
pub type Body = Box<dyn AsRef<str> + Send>;

/// A streamed reply's body: sent chunked as the closure writes it, each write one chunk sent
/// as it is written; the reply ends when the closure returns.
pub type Writes = Box<dyn FnOnce(&mut dyn Write) -> io::Result<()> + Send>;

/// What the connections to a server may take of it.
#[derive(Clone, Copy, Debug)]
pub struct Connections {
    /// The most open at once. One more is answered 503 and closed.
    pub most: usize,
    /// How long one may neither send nor take a byte; `None` for ever, as of all of these.
    pub idle: Option<Duration>,
    /// How long a request may take to come, from its first byte to its body's last.
    pub request: Option<Duration>,
    /// How long a reply may take to go.
    pub reply: Option<Duration>,
    /// The most of a body its handler left that is read, for the requests after it. After a longer
    /// one the connection is closed.
    pub left: u64,
}

/// Before a connection is asked for again when none could be accepted: where the process has no file
/// left to open, the same one fails again at once, until another closes.
const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// Serve `handler` on `listener`, each connection on its own thread, for as long as the process
/// lives. One past the most `connections` is answered 503 and closed, with no thread. A
/// connection that fails is logged, to standard error, and the others go on.
pub fn serve<F>(listener: &TcpListener, connections: Connections, handler: F)
where
    F: Fn(Request<'_>) -> Reply + Send + Sync + 'static,
{
    serve_each(listener.incoming(), connections, handler);
}

/// [`serve`] the connections that `streams` gives, until it ends.
fn serve_each<F>(
    streams: impl Iterator<Item = io::Result<TcpStream>>,
    connections: Connections,
    handler: F,
) where
    F: Fn(Request<'_>) -> Reply + Send + Sync + 'static,
{
    let most = connections.most;
    let handler = Arc::new(handler);
    let open = Arc::new(AtomicUsize::new(0));
    let mut is_failing = false;
    for stream in streams {
        let stream = match stream {
            Ok(stream) => stream,
            Err(why) => {
                if !is_failing {
                    eprintln!("accepting a connection: {why}");
                }
                is_failing = true;
                thread::sleep(ACCEPT_PAUSE);
                continue;
            }
        };
        is_failing = false;
        // Only this thread adds, so the count never passes the limit.
        if open.load(Ordering::Acquire) >= most {
            let busy = Reply::Text(503, format!("more than {most} connections"));
            if let Err(why) = write_reply(&mut BufWriter::new(stream), busy) {
                eprintln!("refusing a connection: {why}");
            }
            continue;
        }
        open.fetch_add(1, Ordering::AcqRel);
        let (handler, served) = (Arc::clone(&handler), Open(Arc::clone(&open)));
        let serve = move || {
            let _served = served;
            if let Err(why) = connection(&stream, connections, &*handler) {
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

/// A connection, no read or write of which lasts longer than it may be idle, nor past the end of the
/// time that what it is part of has.
struct Timed<'a> {
    stream: &'a TcpStream,
    idle: Option<Duration>,
    end: Cell<Option<Instant>>,
}

impl Timed<'_> {
    /// Have what comes next take at most so long in all.
    fn within(&self, most: Option<Duration>) -> io::Result<()> {
        self.end.set(most.map(|most| Instant::now() + most));
        self.stream.set_read_timeout(self.idle)?;
        self.stream.set_write_timeout(self.idle)
    }

    /// How long the next read or write may last, if that is not how long it may be idle.
    fn left(&self) -> io::Result<Option<Duration>> {
        let Some(end) = self.end.get() else {
            return Ok(None);
        };
        match end.saturating_duration_since(Instant::now()) {
            Duration::ZERO => Err(ErrorKind::TimedOut.into()),
            left => Ok(Some(self.idle.map_or(left, |idle| idle.min(left)))),
        }
    }
}

impl Read for &Timed<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(left) = self.left()? {
            self.stream.set_read_timeout(Some(left))?;
        }
        let mut stream = self.stream;
        stream.read(buf)
    }
}

impl Write for &Timed<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(left) = self.left()? {
            self.stream.set_write_timeout(Some(left))?;
        }
        let mut stream = self.stream;
        stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut stream = self.stream;
        stream.flush()
    }
}

/// Whether `stream`, of which nothing is being read, was closed from its other end.
fn is_gone(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return false;
    }
    let next = stream.peek(&mut [0]);
    let blocking = stream.set_nonblocking(false);
    match next {
        Ok(read) => read == 0,
        Err(why) => {
            blocking.is_err()
                || !matches!(why.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
        }
    }
}

/// Requests on one keep-alive connection, in order.
fn connection(
    stream: &TcpStream,
    limits: Connections,
    handler: &dyn Fn(Request<'_>) -> Reply,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let timed = Timed {
        stream,
        idle: limits.idle,
        end: Cell::new(None),
    };
    let mut writer = BufWriter::new(&timed);
    let mut reader = BufReader::with_capacity(READ_BUFFER, &timed);
    loop {
        timed.within(None)?;
        // One that says nothing for so long is done, as one that closes is.
        match reader.fill_buf() {
            Ok(come) if !come.is_empty() => {}
            Err(why) if !is_late(&why) => return Err(why),
            _ => return Ok(()),
        }
        timed.within(limits.request)?;
        let read =
            read_head(&mut reader).and_then(|head| head.map(|head| Head::parse(&head)).transpose());
        let head = match read {
            Ok(Some(head)) => head,
            Ok(None) => return Ok(()),
            Err(why) if why.kind() == ErrorKind::InvalidData => {
                timed.within(limits.reply)?;
                write_reply(&mut writer, Reply::Text(400, why.to_string()))?;
                return linger(&timed, &mut reader);
            }
            Err(why) if is_late(&why) => return Ok(()),
            Err(why) => return Err(why),
        };
        if head.expect_continue {
            writer.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
            writer.flush()?;
        }
        let (reply, whole) = {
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
                is_gone: &|| is_gone(stream),
            });
            // The next request starts after this body, whatever the handler read.
            let most = limits.left.saturating_add(1);
            let left = io::copy(&mut body.take(most), &mut io::sink());
            (reply, left.is_ok_and(|left| left < most))
        };
        timed.within(limits.reply)?;
        write_reply(&mut writer, reply)?;
        if !whole {
            return linger(&timed, &mut reader);
        }
        if head.close {
            return Ok(());
        }
    }
}

fn is_late(why: &io::Error) -> bool {
    matches!(why.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// End a connection whose client may still be sending, once its reply is written.
fn linger(timed: &Timed<'_>, reader: &mut impl Read) -> io::Result<()> {
    timed.stream.shutdown(Shutdown::Write)?;
    timed.within(Some(LINGER))?;
    // However it ends, it is over.
    let _ = io::copy(reader, &mut io::sink());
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
        // Of two lengths, another server on the way here may have taken the other.
        let framed = (headers.iter()).filter(|(name, _)| {
            ["content-length", "transfer-encoding"]
                .iter()
                .any(|it| name.eq_ignore_ascii_case(it))
        });
        if framed.count() > 1 {
            return Err(invalid("more than one length of the body"));
        }
        Ok(Self {
            method: match request.method {
                Some("GET") => Method::Get,
                Some("PUT") => Method::Put,
                Some("POST") => Method::Post,
                _ => Method::Other,
            },
            target: request.path.unwrap_or("/").to_string(),
            length: match header("content-length") {
                Some(value) => (value.parse().ok())
                    // Which parses `+26` too.
                    .filter(|_| value.bytes().all(|byte| byte.is_ascii_digit()))
                    .ok_or_else(|| invalid("unparsable Content-Length"))?,
                None => 0,
            },
            chunked: match header("transfer-encoding").as_deref() {
                None => false,
                Some("chunked") => true,
                Some(_) => return Err(invalid("a Transfer-Encoding other than chunked")),
            },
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
            read_line(&mut self.inner, &mut line)?;
            let size = line.split(';').next().unwrap_or("").trim();
            self.left = (u64::from_str_radix(size, 16).ok())
                .filter(|_| size.bytes().all(|byte| byte.is_ascii_hexdigit()))
                .ok_or_else(|| invalid("bad chunk size"))?;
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
            if crlf != *b"\r\n" {
                return Err(invalid("a chunk longer than its size"));
            }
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
        Reply::Text(code, body) => write_body(writer, code, "text/plain", &[], &body)?,
        Reply::Json(code, headers, body) => {
            write_body(writer, code, "application/json", &headers, (*body).as_ref())?;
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
        for wrong in [&b"+3\r\nabc\r\n0\r\n\r\n"[..], b"3\r\nabcd\r\n0\r\n\r\n"] {
            assert!(chunked(wrong).read_to_end(&mut Vec::new()).is_err());
        }
    }

    const FREE: Connections = Connections {
        most: 8,
        idle: None,
        request: None,
        reply: None,
        left: u64::MAX,
    };

    /// All that a server of `limits` replies to `sent`, on a connection that then stays open.
    fn replies(limits: Connections, sent: &[u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        thread::spawn(move || serve(&listener, limits, |_| Reply::Text(200, "ok".into())));
        // It may stop reading before the end.
        let _ = stream.write_all(sent);
        let mut replies = String::new();
        stream.read_to_string(&mut replies).unwrap();
        replies
    }

    #[test]
    fn a_request_that_is_none_is_told_so() {
        for head in [
            "POST / HTTP/1.1\r\nContent-Length: ten\r\n\r\n",
            "POST / HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n",
            "POST / HTTP/1.1\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n",
            "POST / HTTP/1.1\r\nContent-Length: +5\r\n\r\n",
            "POST / HTTP/1.1\r\nTransfer-Encoding: xchunked\r\n\r\n",
            "\u{16}\u{3}\r\n\r\n",
        ] {
            let said = replies(FREE, head.as_bytes());
            assert!(said.starts_with("HTTP/1.1 400 "), "{head:?}: {said}");
        }
    }

    #[test]
    fn a_body_too_long_to_read_ends_the_connection_after_its_reply() {
        let limits = Connections { left: 10, ..FREE };
        let get = "GET / HTTP/1.1\r\nConnection: close\r\n\r\n";
        let post = |length: usize| format!("POST / HTTP/1.1\r\nContent-Length: {length}\r\n\r\n");
        let short = format!("{}{}{get}", post(10), "x".repeat(10));
        assert_eq!(
            replies(limits, short.as_bytes()).matches("200 OK").count(),
            2
        );
        let long = format!("{}{}", post(1 << 40), "x".repeat(1 << 20));
        assert_eq!(
            replies(limits, long.as_bytes()).matches("200 OK").count(),
            1
        );
    }

    #[test]
    fn a_request_that_trickles_in_is_given_up() {
        let limits = Connections {
            most: 1,
            idle: Some(Duration::from_secs(5)),
            request: Some(Duration::from_millis(200)),
            ..FREE
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        thread::spawn(move || serve(&listener, limits, |_| Reply::Text(200, "ok".into())));
        let began = Instant::now();
        // Until it is closed from there.
        while stream.write_all(b"G").is_ok() {
            assert!(began.elapsed() < Duration::from_secs(3));
            thread::sleep(Duration::from_millis(20));
        }
        assert!(began.elapsed() >= Duration::from_millis(200));
    }

    #[test]
    fn whoever_left_is_known_to_be_gone() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (served, _) = listener.accept().unwrap();
        assert!(!is_gone(&served));
        stream.write_all(b"GET").unwrap();
        assert!(!is_gone(&served));
        assert_eq!((&served).read(&mut [0; 8]).unwrap(), 3);
        drop(stream);
        while !is_gone(&served) {
            thread::yield_now();
        }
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
        let one = Connections { most: 1, ..FREE };
        thread::spawn(move || serve(&listener, one, |_| Reply::Text(200, "ok".into())));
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

    /// As when the process has no file left to open: the same connection fails again at once.
    #[test]
    fn a_connection_that_is_not_accepted_is_not_asked_for_at_once_again() {
        let began = Instant::now();
        let failures = (0..3).map(|_| Err(io::Error::other("no file is left")));
        let connections = Connections {
            most: 1,
            idle: None,
            request: None,
            reply: None,
            left: 0,
        };
        serve_each(failures, connections, |_| Reply::Text(200, String::new()));
        assert!(began.elapsed() >= Duration::from_millis(100));
    }
}
