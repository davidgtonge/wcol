# Adding a scalar SQL function

This follows one small change through every file it touches: a new function of one text value, such as `REVERSE(text)`. The example to copy is `LTRIM`, which is planned as `TextMap::TrimStart`. Search for `TrimStart` and you will find each place below.

A function that is only another spelling of expressions WCOL already computes needs far less: see [the short way](#the-short-way-a-rewrite) first.

Paths are from the repository's root. Line numbers move, so each step names the function or type to look for.

## Before you start

- Decide what the function returns for every input by running it in DuckDB, whose answers WCOL's are checked against: the empty string, `NULL`, text that is not ASCII, and the longest value you can think of.
- Read section 13 of [AGENTS.md](../../AGENTS.md), "Move data once". A text kernel runs once for every row.

## The short way: a rewrite

`expression` in `rust/wcol-plan/src/plan/sql_parser/plan/function.rs` turns a call into other expressions before anything is planned. `LEFT(text, n)` becomes `SUBSTRING(text, 1, n)` there, and `CONCAT_WS` becomes a `SUBSTRING` of joined text. A function written this way needs:

1. an arm in `expression`;
2. cases in the feature matrix and a mention in `docs/sql.md` (steps 6 and 7 below).

Its type comes from the expression it becomes, as `call` in `result_types.rs` asks `expression` first. No kernel, program or wire changes.

## The long way: a new kernel

### 1. The program: say what is computed

`rust/wcol-exec/src/program/compute.rs` holds `TextMap`, the list of ways a text value can be mapped to another. Add a variant with a comment that says what it gives, as DuckDB's function does:

```rust
/// Its code points in the opposite order.
Reverse,
```

`TextMap` is part of a task program: the planner writes it, and the scan that receives it reads it.

### 2. The wire: carry it to the task

Programs travel as bytes, since on Cloudflare the planner and the scan run in different Durable Objects. In `rust/wcol-exec/src/program/compute/wire.rs`:

- add a tag constant after the last one (`TRIM_END` is 8, so the next is 9); never renumber a tag;
- write the tag where `TextMap` is encoded (look for `TextMap::TrimStart => out.push(TRIM_START)`);
- read it back where `MAP_TEXT` is decoded.

The round-trip test in `rust/wcol-exec/src/program/compute/tests.rs` lists one expression of each kind: add yours.

### 3. The kernel: compute it

`rust/wcol-exec/src/kernels/compute/text.rs` computes every `TextMap`. Three places:

- **`Growth::of`** bounds how much longer the output can be than the input. The scan reserves its output buffer from this bound before it runs, so the kernel never allocates as it goes. Reversing code points changes no length, so `Reverse` joins the arm that gives `times(1, 1)`. A bound that is too small is a bug that shows only on unusual data, so write down why yours holds.
- **`Map`**, and `Map::new`, are the map once it is ready to run (a regular expression is compiled here). `Reverse` needs nothing prepared: add the variant and map one to the other.
- **`Map::map_into`** maps one value onto the end of `out`. This is the per-value code. Write straight into `out`; do not build a `String` and copy it.

The compiler then points at one more `match` with no catch-all: `expr_bytes` in `rust/wcol-exec/src/tasks/scan/program.rs`, which counts the bytes a program holds. `Reverse` holds none.

Test the kernel beside it, in `rust/wcol-exec/src/kernels/compute/text/tests.rs`. `maps_give_what_duckdb_does` is a table of map, input and DuckDB's output: add rows for the awkward inputs you tried in DuckDB.

```bash
cd rust && cargo test -p wcol-exec --lib kernels::compute::text
```

### 4. The planner: give the name a meaning

`rust/wcol-plan/src/plan/sql_parser/plan/function.rs`. The parser needs no change: it already reads `name(args)` as a call. In `Columns::call` (or `Columns::composed`, where `LTRIM` is), add an arm that matches the name in lower case and its arguments:

```rust
("reverse", [text]) => self.map_text(text, TextMap::Reverse)?,
```

`map_text` resolves the argument as a text column and fails the plan if it is not one. A call that matches no arm is refused with "a function WCOL does not compute", so a wrong number of arguments is refused too.

Test the plan in `rust/wcol-plan/src/plan/sql_parser/plan/tests.rs`, where `a_text_function_becomes_a_text_column` compares the planned `ColumnExpr`s and `other_text_functions_are_refused` lists calls that must not plan.

### 5. The result type

`rust/wcol-plan/src/plan/sql_parser/result_types.rs` gives every output column its type before the query runs. In `call`, add the name to the arm of functions that give `Text`. Its test, `result_types/tests.rs`, has a table of expression and type.

```bash
cd rust && cargo test -p wcol-plan --lib sql_parser
```

### 6. The feature matrix: check the answer against DuckDB

`tests/fixtures/features/cases.jsonl` has one query a line. Add cases that use the function where it can appear: in `SELECT`, in `WHERE`, as a group key. Use `tests/fixtures/features/tiny.parquet` for awkward values (its column `s` has an empty string, a `NULL` and text that is not ASCII; `make.sql` beside it shows every fixture's rows) and the 500k sample for volume:

```json
{"id":"E900","group":"2. Expressions in SELECT","feature":"reverse() in SELECT","file":"tests/fixtures/features/tiny.parquet","sql":"SELECT id, reverse(s) AS r FROM hits ORDER BY id"}
```

Take an `id` that no case has. Then write DuckDB's answers into `answers.jsonl`. This needs the `duckdb` command, of the version the script names (`VERSION` in `scripts/feature-matrix-answers.ts`):

```bash
DUCKDB=/path/to/duckdb npx tsx scripts/feature-matrix-answers.ts
cd rust && cargo test -p wcol --test feature_matrix
```

The test runs each case on one thread and on four. If a case you did not write now matches DuckDB where it was a listed gap (`KNOWN_GAPS` in `rust/wcol/tests/runtime/feature_matrix.rs`), the test fails until you take it off the list: that is the list staying honest.

### 7. The docs

Add the function to the list under "Runs" in the expressions section of `docs/sql.md`. If [queries.md](../queries.md) told people what to write in its place, change that too. `tests/docs-examples.test.ts` runs the docs' examples, so an example you add must print what the page says.

### 8. Check, and the speed gate

```bash
npm run check:rust
```

A new arm in a `match` that runs once for each value can change the instruction counts of queries that never call your function. CI's `speed-gate` job will say so. If it fails, see [speed-gate.md](../speed-gate.md): either the change costs something it should not, or the baseline is rewritten in the same pull request with the reason.

## What this change did not need

- **The lexer and parser**: a function call is already syntax.
- **The reducer and finaliser**: a scalar function of a column is computed by the scan, before any grouping.
- **The Wasm exports and the TypeScript hosts**: they pass programs along as bytes and never look inside.
- **The Node.js and Python packages**: they return whatever columns the plan gives.
