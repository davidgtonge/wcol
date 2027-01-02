# wcol-remote

Reads files in S3 and at URLs by byte ranges, for [WCOL](https://wcol.dev), a SQL query engine. It
knows nothing of queries or Parquet. It is a crate of its own because it brings an HTTP client and
TLS, which a program that reads only local files can leave out.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`RemoteFile`** is a file as it was when it was opened. If the file changes, later reads fail
  rather than mix two versions.
- **`s3::S3`** and **`web::Web`** are the one `client::Client`, for objects of S3 and for files at
  URLs. It bounds how many requests run at once, and sends one again where that may help.
- **`config::Config`** finds the region, endpoint and credentials as the AWS tools do.
- **`service`** and **`aws`** ask small questions of other services, such as a catalog.

Calls block, as WCOL's I/O threads each wait for one read.

It is built on `wcol-data`, for its errors. `wcol`, `wcol-lake`, `wcol-athena`, `wcol-tables`
and `wcol-server` use it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-remote
```

The tests ask a server that they start on this machine. To try remote files by hand, the example
`serve_files` serves a folder as S3 or a web server does:

```sh
cargo run -p wcol-remote --example serve_files -- ../data 127.0.0.1:9000
```
