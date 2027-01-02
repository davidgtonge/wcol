# Finding your way around

Pages for people changing WCOL itself. To build and test, and for how a change is sent, see [CONTRIBUTING.md](../../CONTRIBUTING.md). The rules a change is reviewed against are in [AGENTS.md](../../AGENTS.md).

- [Glossary](glossary.md): the project's own words, each with the file that defines it.
- [Adding a scalar SQL function](scalar-function.md): one change followed through every file it touches.
- [Adding an aggregate, or a file format](outlines.md): outlines only, not yet followed through.

## Read first

1. [architecture.md](../architecture.md): the pieces, and a query from end to end.
2. [crate-layout.md](../crate-layout.md): what each Rust crate owns, and which may depend on which.
3. [sql.md](../sql.md): the SQL that runs today and the SQL that is refused.

The longer design notes ([native-host.md](../native-host.md), [scan-task.md](../scan-task.md), and those in `rust/wcol-aggregate/docs/` and `rust/wcol-parquet/docs/`) are dated records of decisions. Read the section a code comment points to, not the whole note. [docs/diary/](../diary/README.md) says what was tried and rejected: look there before proposing a change to spill, hashing or compression.

## Where a change starts

| To change | Start in | Its tests |
|---|---|---|
| What SQL parses | `rust/wcol-plan/src/plan/sql_parser/lexer.rs`, `parser/`, `ast.rs` | `sql_parser/tests.rs` |
| What a function or expression plans to | `rust/wcol-plan/src/plan/sql_parser/plan/` | `plan/tests.rs`, `plan/typed_tests.rs` |
| A result column's type | `rust/wcol-plan/src/plan/sql_parser/result_types.rs` | `result_types/tests.rs` |
| The graph a query becomes | `rust/wcol-plan/src/plan/physical_plan/`, `execution_graph/` | `physical_plan/tests/` |
| How a value is computed | `rust/wcol-exec/src/kernels/` | a `tests.rs` beside each kernel |
| How a filter is evaluated | `rust/wcol-predicate/src/` | `rust/wcol-predicate/tests/` |
| Parquet reading or writing | `rust/wcol-parquet/src/` | `rust/wcol-parquet/tests/` |
| Grouping, aggregates, spill | `rust/wcol-aggregate/src/` | `rust/wcol-aggregate/tests/`, `src/tests.rs` |
| CSV reading | `rust/wcol-plan/src/plan/csv.rs` (dialect, types, splits), `rust/wcol-exec/src/tasks/scan/csv/` (decoding), [csv.md](../csv.md) | `plan/csv/tests.rs`, and beside the decoder |
| Vortex reading | `rust/wcol-vortex/` (footer, decoding), `rust/wcol-plan/src/plan/vortex.rs` (types, splits), `rust/wcol-exec/src/tasks/scan/vortex.rs`, [vortex.md](../vortex.md) | `wcol-vortex/tests/`, `wcol/tests/runtime/vortex.rs` |
| The `wcol` command's options | `rust/wcol/src/command/args.rs` | `rust/wcol/tests/runtime/command.rs` |
| The native host (threads, memory) | `rust/wcol-host/src/run_native/` | `run_native/tests.rs` |
| Running a graph on Workers or in the browser | `src/runtime/` | `tests/*.test.ts` |
| Cloudflare jobs, attempts, publication | `cloudflare/src/coordinator/` | `tests/*.test.ts` |
| The Node.js package | `nodejs/`, `rust/wcol-nodejs/` | `nodejs/test/` |
| The Python package | `python/`, `rust/wcol-python/` | `python/tests/` |

## The tests that check answers

- **The feature matrix** (`rust/wcol/tests/runtime/feature_matrix.rs`) runs every query in `tests/fixtures/features/cases.jsonl` and compares it with DuckDB's answer, cached in `answers.jsonl` beside it, so the test needs no DuckDB. A case ends as a match, a refusal, or a listed known gap, and a list that has gone stale fails the test. A change to SQL adds its cases here.
- **ClickBench answers** (`npm run bench:native -- --answers`) check the 43 ClickBench queries on the 500,000-row sample against DuckDB. CI's `answers` job runs it.
- **The docs' examples** (`tests/docs-examples.test.ts`) run every example in `docs/*.md` and compare what it prints with what the page shows.

## One test at a time

From `rust/`:

```bash
cargo test -p wcol-plan --lib sql_parser::plan      # the planner's tests of functions and expressions
cargo test -p wcol-exec --lib kernels::compute      # the computing kernels
cargo test -p wcol --test feature_matrix            # every case, against DuckDB's cached answers
```

From the repository's root, one TypeScript test file:

```bash
npx tsx --test tests/architecture.test.ts
```
