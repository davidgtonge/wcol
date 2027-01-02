# wcol-parquet

The Parquet reader and writer of [WCOL](https://wcol.dev), a SQL query engine. It does no I/O: it
says which bytes it needs, and its caller reads them. That is why the same code runs natively, in a
browser and on Cloudflare Workers, and why it is a crate of its own.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`plan_footer`** reads a file's footer into a `Plan`: its columns, its row groups and their
  statistics.
- **`Scanner`** decodes columns into batches. Its caller calls `step` with an `Event`, and does the
  `Action` that comes back: read these bytes, take this batch. Its memory is sized when it is made,
  and grows only if the caller lets it.
- **`ParquetEncode`** takes batches and gives the bytes of a Parquet file.

[docs/scanner.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/scanner.md)
has the scanner's design, and
[AGENTS.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/AGENTS.md) the rules for
a change.

It always reads Snappy. The features `gzip` and `zstd` add GZIP and ZSTD pages, and are on by
default. `zstd` needs a C compiler.

It is built on `wcol-data`, `wcol-predicate` and `wcol-snappy`. `wcol-exec`, `wcol-plan`, `wcol`,
`wcol-server` and `wcol-datafusion` use it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-parquet
```
