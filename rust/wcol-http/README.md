# wcol-http

A small HTTP/1.1 server with one thread for each connection. It is a crate of its own because
[`wcol-server`](../wcol-server) and [`wcol-reducer-server`](../wcol-reducer-server) share it. The
reducer server needs each connection heard at once, as a request there may stream for seconds. It is
internal to WCOL, is not published, and promises no stable interface.

It has request bodies with a length or in chunks, keep-alive, and replies that are text, JSON or a
stream. It has no TLS and no routes.

```rust,no_run
use std::net::TcpListener;
use std::time::Duration;

use wcol_http::{serve, Connections, Reply, Request};

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    let connections = Connections {
        most: 64,
        idle: Some(Duration::from_secs(60)),
        request: Some(Duration::from_secs(30)),
        reply: None,
        left: 1 << 20,
    };
    serve(&listener, connections, |request: Request<'_>| {
        Reply::Text(200, format!("you asked for {}\n", request.target))
    });
    Ok(())
}
```

`Connections` bounds what clients may take. One connection more than `most` gets status 503.

All of it is in `src/lib.rs`. It is built on no other WCOL crate. Besides the two servers,
[`wcol-request`](../wcol-request) and [`wcol-athena`](../wcol-athena) use its types.

## Tests

From `rust/`:

```sh
cargo test -p wcol-http
```
