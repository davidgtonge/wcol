# wcol-tables

Keeps tables open between queries, and opens them for each query. A table is of Parquet or CSV files
on this machine, of Parquet files in S3 or at URLs, or an Iceberg one of a catalog's. What is read of
files elsewhere goes through one cache on local disk. It is a crate of its own because that is the
same for every program that stays up between queries, whether it is a server or not. It is internal to
WCOL, is not published, and promises no stable interface.

## Where to start

- **`engine::Engine`** says what a table is now (`read`), and opens tables as they were then for one
  query (`open`). What it gives is a [`wcol`](../wcol) query's `Tables`, and `wcol` plans and runs it.
- **`tables`** says what tables there are, and what one version of each is.
- **`remote`** reads files elsewhere through the cache.
- **`lake`** opens the Iceberg tables of a catalog, and keeps the footers of their files in memory. It
  needs the feature `iceberg`, which is off unless asked for: without it there is no such table, and
  `no_lake.rs` is in its place.
- **`prefetch.rs`** fetches ahead what a query's scans may read.

It does nothing of its own between calls. Who uses it says when a table is looked at again, how many
queries run at once, and how long each may take.

It is built on `wcol`, [`wcol-cache`](../wcol-cache), [`wcol-lake`](../wcol-lake) and
[`wcol-remote`](../wcol-remote), and on the crates below those. [`wcol-server`](../wcol-server) uses
it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-tables --features iceberg
```

Most of what it does is tested with [`wcol-server`](../wcol-server), in its `tests/files.rs` and
`tests/lake.rs`:

```sh
cargo test -p wcol-server
```

They need no S3 or catalog, as they start their own.
