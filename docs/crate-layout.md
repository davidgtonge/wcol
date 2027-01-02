# Crate map

The Rust workspace is `rust/`, with twenty-seven crates (`rust/Cargo.toml`). WCOL is a set of small computational kernels, composed into stateful tasks, composed into an execution graph. The crates follow that order: data and kernels at the bottom, tasks above them, the planner above the tasks, the native host that runs a planned graph above that, and the programs people run at the top.

How the crates came to be laid out this way is in the [record of the migration](diary/records/crate-layout-migration.md).

## Dependencies

Each crate builds only on the WCOL crates listed beside it. `tests/architecture.test.ts` reads `cargo metadata` and fails on any other dependency, so a new one means changing that test and this page in the same change.

```text
wcol-data             nothing of WCOL's
wcol-iceberg          nothing of WCOL's
wcol-delta            wcol-iceberg, wcol-data
wcol-snappy           nothing of WCOL's
wcol-http             nothing of WCOL's
wcol-remote           wcol-data (its errors)
wcol-cache            wcol-data (its errors)
wcol-aggregate        wcol-data (the WCS1 envelope only)
wcol-predicate        wcol-data
wcol-parquet          wcol-data, wcol-predicate, wcol-snappy
wcol-vortex           wcol-data, wcol-predicate
wcol-exec             wcol-data, wcol-predicate, wcol-parquet, wcol-vortex, wcol-aggregate
wcol-plan             wcol-exec, wcol-parquet, wcol-vortex, wcol-aggregate, wcol-predicate, wcol-data, wcol-iceberg, wcol-delta
wcol-host             wcol-plan (the graph's types only), wcol-exec, wcol-data
wcol                  wcol-host, wcol-plan, wcol-exec, wcol-parquet, wcol-data, wcol-remote
wcol-request          wcol-http, wcol-data
wcol-athena           wcol-plan, wcol-remote, wcol-request, wcol-http, wcol-data
wcol-lake             wcol-plan, wcol-remote, wcol-cache, wcol-data
wcol-node-wasm        wcol-exec
wcol-coordinator-wasm wcol-exec, wcol-plan
wcol-reducer-server   wcol-host, wcol-exec, wcol-data, wcol-http
wcol-tables           wcol, wcol-host, wcol-plan, wcol-exec, wcol-parquet, wcol-data, wcol-remote, wcol-cache, wcol-lake
wcol-server           wcol, wcol-tables, wcol-host, wcol-plan, wcol-data, wcol-remote, wcol-cache, wcol-lake, wcol-athena, wcol-request, wcol-http
wcol-arrow            wcol, wcol-data
wcol-nodejs           wcol, wcol-arrow, wcol-host, wcol-plan, wcol-exec, wcol-data
wcol-python           wcol, wcol-arrow, wcol-host, wcol-data
wcol-adbc             wcol, wcol-arrow, wcol-plan, wcol-data
```

`wcol-exec` does not depend on `wcol-plan`: the planner writes the programs that tasks run, and the tasks know nothing of SQL.

## The crates

### Data and kernels

**[`wcol-data`](../rust/wcol-data/)** holds the representations every other crate shares: batches and their column views, dictionaries, the selection mask's layout, the column catalog, dates, and the wire that data travels on (WCS1 frames, and the row-frame and dictionary-frame payloads). The error type and its classes, `WcolError` and `ErrorClass`, are here too (`src/error.rs`), and `Until`, which says how long work is wanted (`src/stop.rs`).

**[`wcol-predicate`](../rust/wcol-predicate/)** is the predicate vocabulary (`Predicate`), its compilation, and the kernels that evaluate a predicate over a batch into a selection mask. The planner writes predicates and task programs carry them.

**[`wcol-snappy`](../rust/wcol-snappy/)** compresses and decompresses raw Snappy blocks, in buffers that its caller gives. It allocates nothing and knows nothing of Parquet. `wcol-parquet` decompresses pages with it, and its writer compresses them: `compact-parquet-thrift` encodes a page and is given the compressor.

**[`wcol-parquet`](../rust/wcol-parquet/)** is the scanner and the Parquet writer. It decodes column chunks into batches within one memory budget, sized when the scanner is built. It does no I/O: the host performs the reads it asks for. It also holds the footer reader and the footer plan that the planner reads. Its own notes are in `rust/wcol-parquet/docs/`.

**[`wcol-vortex`](../rust/wcol-vortex/)** reads Vortex files without the Vortex library: the footer, and a scanner that does no I/O and lends the batches Parquet's does. It reads what the default writer gives for ClickBench, of the frozen edition `core2026.08.1`, and refuses other layouts, arrays and types by their IDs. `wcol-exec` and `wcol-plan` use it under their feature `vortex`, which no Wasm build turns on, and which `wcol` has off unless asked for: `cargo build -p wcol --features vortex` makes a command that reads [Vortex files](vortex.md) ([design](diary/decisions/vortex-scanner.md)).

**[`wcol-aggregate`](../rust/wcol-aggregate/)** is the reducer: the group table, the aggregates and sketches, the combiner a scan uses for partial aggregation, partial frames, and spill and merge. It is a step function from an event to an action, and the host does its I/O. Of `wcol-data` it uses only the WCS1 envelope. Its own notes are in `rust/wcol-aggregate/docs/`.

**[`wcol-iceberg`](../rust/wcol-iceberg/)** reads an Iceberg table's metadata, manifest lists and manifests, and writes them for an append, without I/O. It refuses what it does not know rather than pass over it.

**[`wcol-delta`](../rust/wcol-delta/)** reads a Delta Lake table's log, without I/O: the columns of one of its versions, and the files that hold its rows with the rows deleted from each and the values of its partition. What the two formats have alike is `wcol-iceberg`'s: the column types, the ranges of a file's values, the constants that its partition has, the bitmaps of deleted rows, and the bound on the memory that metadata takes. Where the log has a checkpoint, a version is read from the newest whole one and the commits after it. It refuses a table that uses a feature it does not know, and one that needs a checkpoint named by a UUID. `wcol-plan` turns a checkpoint, which is Parquet, into the text of a commit, and plans with this crate under the feature `delta`, as it does an Iceberg table's files, and `wcol` reads the log of a table in a folder under its own feature of that name. Both are off unless asked for: `cargo build -p wcol --features delta` makes a command that takes such a folder in place of a file.

**[`wcol-remote`](../rust/wcol-remote/)** reads files in S3 and at URLs by byte ranges: the HTTP client, its bound on requests at once, retries, request signatures, the AWS settings and a role's keys. It also asks services small questions, as a catalog's and AWS's own APIs. It knows nothing of queries or Parquet.

**[`wcol-cache`](../rust/wcol-cache/)** keeps what is read of files elsewhere: blocks of them on local disk under S3-FIFO, and small values in memory. Whoever uses it names a file, fetches its bytes and gives it a disk (`Disk`), so it knows nothing of S3, URLs, Parquet or queries. A name stands for the same bytes for ever, so that of a file that may change holds its version.

**[`wcol-http`](../rust/wcol-http/)** is a minimal HTTP/1.1 server, one thread per connection, for `wcol-reducer-server` and `wcol-server`.

**[`wcol-request`](../rust/wcol-request/)** is what bounds a request of a server's, whoever answers it: how long it is wanted, with a thread that watches for its end (`Watch`), and the memory its answer holds until it is sent (`Room`). `wcol-server` and `wcol-athena` share one `Room`, so that Athena's answers and the server's own count together.

### Tasks

**[`wcol-exec`](../rust/wcol-exec/)** holds the stateful tasks a query's graph runs (scan, reduce, join, finalise, page copy, and with the `kmeans` feature iterative), the kernels they call, the programs that configure them, the ports and spill protocol between a task and its host, and the Wasm exports. One rule keeps it in order: tasks call kernels, and kernels never call tasks. Each module uses only those below it, and `tests/architecture.test.ts` checks that too. The modules, highest first:

```text
wcol-exec/src/
  ffi/            the exports, which each Wasm build selects
  stream_pool/    one task's session with its host, and each kind of task's step
  tasks/          scan/ reduce/ join/ finalise/ page_copy/ and the row sinks: state, events, actions
  transport/      ports, frames on edges, the spill protocol
  kernels/        compute/ filter/ sort/ window/ project.rs range.rs kmeans/: borrowed in, caller-owned out
  program/        the task programs and their wire
```

### Planner

**[`wcol-plan`](../rust/wcol-plan/)** turns SQL into a job: parsing (`src/plan/sql_parser/`), the logical and physical plans, and the execution graph of tasks and edges. It also plans CSV and Vortex reads, Iceberg tables and joins. It says what output a query wants, not how to encode it.

### Native host

**[`wcol-host`](../rust/wcol-host/)** runs one planned graph in this process: every task on one thread or a pool of them (`src/run_native/`), within a memory budget, reading its sources by byte ranges and writing each sink to a writer its caller gives. It also holds reads and writes at an offset of a file (`src/file_at.rs`), the memory a process may use (`src/usable_memory.rs`), and what a run is measured with (`src/alloc_track.rs`, `src/usage.rs`). It plans nothing, and knows no SQL, no Parquet footer and no job of several graphs: those are `wcol`'s. What it owns and must not do is in `rust/wcol-host/AGENTS.md`, and its design in [native-host.md](native-host.md).

### Tables elsewhere

**[`wcol-lake`](../rust/wcol-lake/)** says which files an Iceberg table of a catalog is of now, and which of those a query may need. The catalog is one of the Iceberg REST protocol, or AWS Glue. `wcol-plan` reads the metadata and names the next files to read; this crate fetches them and keeps them in memory. It opens no data file and runs no query, so it knows nothing of the native host.

**[`wcol-tables`](../rust/wcol-tables/)** keeps tables open between queries, and opens them for each query, which `wcol` then plans and runs. A table is of files on this machine, in S3 and at URLs, or, with its feature `iceberg`, an Iceberg one (`wcol-lake`). Files stay open with their footers, and blocks of those elsewhere are in one `wcol-cache`. It does nothing of its own between calls, and knows nothing of who asks: a program that has it says when a table is looked at again and how many queries run at once.

**[`wcol-athena`](../rust/wcol-athena/)** puts Amazon Athena beside a query server. It hands Athena what the server did not answer, and answers Athena's own API, so that Athena's clients need only the server's address. Of the server it knows one trait, `Here`: answer this SQL while the request lasts, or say why not. It has no engine.

### Programs

**[`wcol`](../rust/wcol/)** is what people run natively, on `wcol-host`: the `wcol` command (`src/command.rs`, `src/main.rs`), a job of several graphs and its answer as JSON (`src/native_job.rs`), a query over files (`src/query.rs`) as typed rows (`src/query/rows.rs`) or through Arrow's C interface (`src/arrow_c.rs`), which tables in memory come by too, Parquet export, and the `native_bench` binary that the speed gate and the benchmarks run. Most end-to-end tests are in `rust/wcol/tests/`.

**[`wcol-arrow`](../rust/wcol-arrow/)** takes record batches of the `arrow` crates as tables and gives answers as them ([arrow.md](arrow.md)), over that interface. It is a crate of its own so that `wcol` depends on none of Arrow's, whose major versions come often.

**[`wcol-datafusion`](../rust/wcol-datafusion/)** makes a WCOL query a table of DataFusion's ([datafusion.md](datafusion.md)), over `wcol-arrow`. It is a workspace of its own, `rust/wcol-datafusion/`, with its own lock file and toolchain: DataFusion needs a newer Rust than the rest is built with, and its many crates would slow every build here.

**[`wcol-node-wasm`](../rust/wcol-node-wasm/)** and **[`wcol-coordinator-wasm`](../rust/wcol-coordinator-wasm/)** are the two Wasm builds. Each only chooses which of `wcol-exec`'s exports to keep; the coordinator's adds the planner. The TypeScript hosts in `src/` and `cloudflare/` load them.

**[`wcol-reducer-server`](../rust/wcol-reducer-server/)** serves one reducer over HTTP, for a Cloudflare Container. It runs the reducer on `wcol-host` and has no reduction, scheduling or spill logic of its own.

**[`wcol-server`](../rust/wcol-server/)** answers SQL over HTTP, of files on its machine, in S3 and at URLs, and of Iceberg tables ([server.md](server.md)). `wcol-tables` keeps the tables open and `wcol` runs the queries, of which the server lets a bounded number run at once. It looks every few seconds at whether each table changed. With `--athena`, and only then, `wcol-athena` stands beside it ([athena.md](athena.md)). It alone turns on `wcol-plan`'s `trino` feature and `wcol-tables`' `iceberg`.

**[`wcol-nodejs`](../rust/wcol-nodejs/)** is the native add-on of the `@wcol/node` npm package (`nodejs/`). All of its `unsafe` is in `src/napi.rs`.

**[`wcol-python`](../rust/wcol-python/)** is the extension module of the `wcol` Python package (`python/`). CI tests it apart from the workspace, because it links Python.

**[`wcol-adbc`](../rust/wcol-adbc/)** is an ADBC driver, a shared library that a client of ADBC's loads to run SQL over a folder of Parquet files in its own process ([adbc.md](adbc.md)). A prototype. ADBC's C functions are `adbc_ffi`'s, and the answers `wcol-arrow`'s.

## Where to start

- To change what SQL is accepted or how it is planned, start in `rust/wcol-plan/src/plan/sql_parser/`.
- To change how values are computed, start in `rust/wcol-exec/src/kernels/`.
- To change how Parquet is read or written, start in `rust/wcol-parquet/src/`.
- To change grouping, aggregates or spill, start in `rust/wcol-aggregate/src/`, and read its `AGENTS.md` first.
- To change how a graph is run natively (threads, memory, I/O), start in `rust/wcol-host/src/run_native/`, and read its `AGENTS.md` first.
- To change the command, start in `rust/wcol/src/command.rs`; its options are in `command/args.rs`.
- To see a whole query run, read a test in `rust/wcol/tests/` and follow it down.
