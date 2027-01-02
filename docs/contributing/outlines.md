# Outlines: an aggregate, and a file format

These two are outlines, not walkthroughs. They list where to look, from reading the code's layout and its module comments, but nobody has yet followed either change through from start to finish and written down every file, as [the scalar function page](scalar-function.md) does. Expect to find steps that are missing here. If you make one of these changes, turning its outline into a walkthrough is a welcome part of the pull request.

Open an issue before starting either: both touch hot paths and the wire.

## An aggregate function

An aggregate has more parts than a scalar function, because its state travels: a scan's combiner starts it, partial frames carry it, a reducer merges it, spill writes and reads it, and the finaliser turns it into a value.

1. **Read first**: `rust/wcol-aggregate/AGENTS.md`, the crate's root comment in `rust/wcol-aggregate/src/lib.rs`, and `rust/wcol-aggregate/docs/`.
2. **Syntax and name**: aggregate names are recognised in `rust/wcol-plan/src/plan/sql_parser/` (`ast.rs` maps names such as `stddev_samp` to their kind; `parser/expr.rs` parses the call).
3. **Planning**: `rust/wcol-plan/src/plan/sql_parser/plan/aggregate.rs`, and the result's type in `result_types.rs`.
4. **The program**: `rust/wcol-exec/src/program/aggregates.rs` is how a task is told which aggregates to compute.
5. **State, update and merge**: `rust/wcol-aggregate/src/agg.rs` and `agg/` (what an aggregate reads of each row, and how a row updates a state), `schema.rs` (a state's layout), and `sketch.rs` for the approximate ones.
6. **Frames and spill**: `rust/wcol-aggregate/src/frame.rs`. A state with a fixed width should need nothing new here; one that grows does.
7. **Tests**: the crate's own (`cargo test -p wcol-aggregate`), then cases in the feature matrix as for a scalar function, including the case where the reducer spills.
8. **The speed gate**, as the update of a state runs once for every row.

## A file format

WCOL reads Parquet, CSV and Iceberg tables, and [Vortex files](../vortex.md) under a feature. CSV is the nearest example of adding one, as it was added beside Parquet.

1. **Read first**: [csv.md](../csv.md), which says what the CSV reader accepts and refuses, and why.
2. **The table, as the planner sees it**: `rust/wcol-plan/src/plan/csv.rs` works out a file's dialect, columns, types and splits from samples. `rust/wcol-plan/src/plan/table_files.rs` and `job_plan/` are where a job's tables and their files are described.
3. **The scan's input**: `rust/wcol-exec/src/tasks/scan/input.rs` and `tasks/scan/csv/` decode a split into the batches the rest of the scan already takes. Everything after decoding (filter, compute, combine, send) is shared and should not change.
4. **A Cargo feature**: CSV is behind the `csv` feature of `wcol-exec` and `wcol-plan`, so the Wasm builds can leave it out. A new format should be too.
5. **Every host**: the format's reads go through the host, as all I/O does. Check the native host (`rust/wcol-host/src/run_native/`), the command (`rust/wcol/src/command.rs`, which chooses a reader by the file's name) and the TypeScript hosts if the format is to work there.
6. **Tests and docs**: fixtures under `tests/fixtures/`, cases in the feature matrix, a page in `docs/`, and the format's limits stated as refusals with a reason.
