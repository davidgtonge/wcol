# wcol-plan

The planner of [WCOL](https://wcol.dev), a SQL query engine. It takes a job (SQL, and the footers of
the files that it reads) and gives a graph of tasks with a program for each. It runs nothing and
reads no file. It is a crate of its own so that the Wasm that only runs tasks has no planner in it.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

All of it is in `src/plan/`:

- **`sql_parser/`** reads the SQL and says what each name and function means.
- **`logical.rs`** and **`physical_plan/`** choose what each scan reads and what runs after the
  scans. `Shape` lists the choices.
- **`execution_graph/`** makes the graph: an `ExecutionPlan` of tasks and edges.
- **`job_plan.rs`** is how a host calls it. `job_sources` names the files whose footers are needed,
  and `plan_next` plans the next graph of a job, as a job may take several.

The features `csv`, `delta`, `iceberg`, `kmeans`, `native` and `trino` add what only some builds need.
[docs/sql.md](https://github.com/davidgtonge/wcol/blob/main/docs/sql.md) has the SQL that runs.

It is built on `wcol-exec`, whose programs it writes, and on the crates below that, with
`wcol-iceberg` for Iceberg tables and `wcol-delta` for Delta Lake's. `wcol`, `wcol-host`, the coordinator Wasm and the server's crates
use it. [The crate map](https://github.com/davidgtonge/wcol/blob/main/docs/crate-layout.md) has them
all.

## Tests

From `rust/`, the whole crate, or one part of it:

```sh
cargo test -p wcol-plan
cargo test -p wcol-plan --lib sql_parser
```

Tests of an optional part need its feature, as in `--features iceberg`.
