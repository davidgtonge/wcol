# wcol-host: agent guidelines

These apply to `rust/wcol-host` on top of the repository's `AGENTS.md`.

## What it owns

The native host is the imperative shell that runs one planned graph in this process. The planner (`wcol-plan`) decided the tasks, their slots and their edges; the tasks (`wcol-exec`) do the work; this crate executes those decisions and does their I/O.

- `run_native`: every task of an `ExecutionPlan`, on one thread or a pool, within a memory budget. Sources are byte ranges (`Source`: a file, or a `RangeRead` its caller gives), sinks are writers its caller gives, and what comes back is what the run measured (`NativeRun`) or how it failed (`NativeError`, with its class). `alone` runs one task whose edges cross to another process.
- `file_at`: reads and writes at an offset of a shared file, temporary files, and the class of a failed file operation.
- `usable_memory`: the memory this process may use, and a budget from it.
- `alloc_track` and `usage`: what a run is measured with, and mimalloc's settings.

## What it must not do

- No planning: it reads tasks and edges from the graph and re-derives nothing. A graph it cannot run is an error, never a different graph.
- No SQL, no Parquet footers, no jobs of several graphs, no answer formats. Those are `wcol`'s, which calls this crate once for each graph.
- Of `wcol-plan`, only the graph: the types in `wcol_plan::plan::execution_graph`, and the constant `physical_plan::ROW_SCAN_EIGHTHS`. Cargo does not enforce this. The graph's types live in the planner's crate, so the whole of `wcol-plan`, its SQL parser included, is a dependency and is built. A rule keeps the rest out, and `tests/architecture.test.ts` fails on any other `wcol_plan` path here.
- No network client and no dependency on one. A remote file is a `RangeRead` that the caller implements, as `wcol` does for `wcol-remote`'s files (`rust/wcol/src/remote.rs`).
- No dependency on `wcol`, the bindings or the server: they depend on this crate.
- No new public item without a user outside the crate. A test's fake goes behind `test-support`.
- No global state beyond what is there and documented where it is: the allocator's counters, the count that names temporary files, and the cgroup's open file.

## Speed

The task loop (`run_native/task.rs`), the edges (`edge.rs`) and the I/O path (`io.rs`, `spill.rs`, `file_at.rs`) run for every frame and every read. The host copies no frame byte: buffers move. Add no allocation, lock or dynamic dispatch there. CI's speed gate counts instructions on every pull request that touches native code, and a change here must leave it flat.

`unsafe` is for the OS and the allocator, each use allowed where it is, with its reason.

## Commands

From `rust/`:

- `cargo test -p wcol-host --features native`
- `cargo clippy -p wcol-host --all-targets --features native -- -D warnings`

The end-to-end tests that run whole jobs on this host are in `rust/wcol/tests/`.
