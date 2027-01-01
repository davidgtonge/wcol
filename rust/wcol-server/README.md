# wcol-server

A query server: SQL over HTTP. It reads Parquet and CSV files on its own machine, Parquet files in
S3 and at URLs, and Iceberg tables. It is a program of its own, apart from the `wcol` command,
because it keeps files open and blocks of them on disk between queries. It is new, and in no release
yet.

To try it on the sample file, from `rust/`:

```sh
cargo run -p wcol-server -- --source hits=../data/hits_subset_500k.parquet
```

Then, from another terminal:

```sh
curl localhost:8080/query -d 'SELECT COUNT(*) FROM hits'
```

Add `--release` to see its real speed. **There is no authentication**, so it listens to its own
machine alone unless told otherwise. [docs/server.md](../../docs/server.md) has every setting, and
how to run it in a container.

## Where to start

- **`server::Server`** takes requests, and gives each query its turn.
- **`engine::Engine`** plans and runs one query, on [`wcol`](../wcol)'s native host.
- **`tables`** says what tables there are. `versions.rs` looks at whether their files changed.
- **`remote`** reads files elsewhere through the cache.

It is built on most of the other crates: [the crate map](../../docs/crate-layout.md) lists them. Its
Rust library is for the program itself, its tests and its examples, and promises no stable
interface.

## Tests

From `rust/`:

```sh
cargo test -p wcol-server
```

They need no S3 or catalog: `tests/` starts its own.
