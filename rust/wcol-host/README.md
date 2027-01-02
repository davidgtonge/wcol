# wcol-host

Runs one planned graph of [WCOL](https://wcol.dev), a SQL query engine, in this process, on one
thread or many and within a memory budget. The planner decided the tasks, and `wcol-exec` has their
code. This crate does their I/O and moves data between them. It is a crate of its own so that the
`wcol` library and the container reducer run tasks the same way.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`run_native::run_native`** takes an `ExecutionPlan`, its `Source`s, an `Executor`, a budget in
  bytes and a writer for each output. It gives a `NativeRun`, which says what the run measured, or a
  `NativeError`.
- **`run_native::RangeRead`** is how a caller gives it a file that is not on this machine.
- **`file_at`** reads and writes at an offset of a file, and makes temporary files.
- **`usable_memory`** says how much memory the process may use.
- **`alloc_track` and `usage`** measure a run.

It knows no SQL and plans nothing.
[AGENTS.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-host/AGENTS.md) says what
belongs here, and
[docs/native-host.md](https://github.com/davidgtonge/wcol/blob/main/docs/native-host.md) has the
design.

It is built on `wcol-exec`, `wcol-data` and the graph's types in `wcol-plan`. `wcol`, `wcol-tables`,
`wcol-server`, `wcol-reducer-server`, `wcol-nodejs` and `wcol-python` use it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-host --features native
```

Tests that run whole queries on it are in `rust/wcol/tests/`.
