# wcol-exec

The tasks that a query of [WCOL](https://wcol.dev), a SQL query engine, is made of: scan, reduce,
join, finalise and a few more. A task takes a program, which the planner wrote, and streams of data.
It knows nothing of SQL, files or threads, so the native host, the browser and Cloudflare Workers
all run the same one.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`ffi`** has the functions that the Wasm builds export, and all of the crate's `unsafe`.
- **`stream_pool`** has `StreamPoolSession`, one task as its host sees it. The host opens it with a
  program, moves bytes in and out of its ports, and calls `step` until it has finished.
- **`tasks`** has each kind of task, and the sinks that rows go to.
- **`transport`** has the ports, and how a task asks its host to write to disk and read back.
- **`kernels`** compute, sort, filter and run window functions. They never call a task.
- **`program`** is what the planner writes and a task reads.

Each module uses only those below it in this list. The features `gzip`, `zstd`, `csv`, `kmeans`,
`coordinator` and `native` add what only some builds need; `Cargo.toml` says what each is.

It is built on `wcol-data`, `wcol-predicate`, `wcol-parquet` and `wcol-aggregate`. The planner, the
hosts and the Wasm builds use it.
[The crate map](https://github.com/davidgtonge/wcol/blob/main/docs/crate-layout.md) has them all.

## Tests

From `rust/`:

```sh
cargo test -p wcol-exec
```
