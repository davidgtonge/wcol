# WCOL as a library, with Arrow in and out

Status (2026-12-23): a design and a prototype, on the branch `arrow-lab`. Nothing here has landed.
Text marked **measured** ran on that branch. Text marked **expected** did not.

## Recommendation

1. **Make `wcol` a library with one small API**, over the `Query::rows` that the Node.js package
   brings. Keep every other crate private to us.
2. **Land Arrow output first**, behind a cargo feature `arrow` that is off by default. It is a
   reader of `Query::rows`: about 450 lines and 150 of tests, all in `rust/wcol`.
3. **Land Arrow input second**, after the CSV source. It is a third kind of scan input beside
   Parquet and CSV, not another path.
4. **Use three of the `arrow` crates**, and offer Arrow's C stream for everyone else: Python,
   other languages, and Rust programs on another Arrow version.
5. **Do not publish to crates.io yet.** A git dependency is enough to learn whether anyone wants
   it, and the name `wcol` there belongs to another project.

## The API

```rust
use wcol::Session;

// A table, and what a query may use. Cheap to clone. Queries may run at once from any thread.
let hits = Session::parquet("hits", "hits.parquet")?.threads(8).memory(4 << 30);

// Rows as Arrow, a batch at a time, while the query runs.
let answer = hits.query("SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL")?;
let schema = answer.schema().clone();
let cancel = answer.canceller();          // cancel.cancel() works from any thread
for batch in answer {                     // dropping the answer cancels the query too
    let batch: arrow_array::RecordBatch = batch?;
}

// Record batches as a table. WCOL reads them where they are.
let users = Session::arrow("users", &schema, &batches)?;

// For Python, C, or another version of the arrow crates.
let stream = FFI_ArrowArrayStream::new(Box::new(Reader(answer)));
```

This is the API of the prototype, and it runs. Two changes are due before it lands. A job read one
table when this branch began, and other work changes that, so the API should become
`Session::new().parquet("a", ..)?.arrow("b", ..)?`. And the default memory should be the one the
Node work moves into the library (`usable_memory`), not a fixed 1 GiB.

**Errors** are `WcolError`, which has four classes: `Refused`, `BadInput`, `Retryable` and `Bug`.
`query` returns the errors of planning. Errors while it runs come from the iterator, which then
ends. A cancelled query ends with `Retryable`; it should get a class of its own.

**Nothing global stands in the way.** **Measured:** 12 queries at once over one session each gave
the answer they give alone, a query cancelled from another thread ended with an error, and a
dropped answer let go of its table. The memory budget is per query. A budget shared by all of a
session's queries is a later step.

**What stops being public.** `wcol` shows its insides today: `run_native` (`Prepared`, `alone`,
`outside`, `Ring`, `Sending`, `Run` and more), `native_job`, `footer_cache`, `alloc_track` and
`usage`. The reducer server and the benches use them, so they go under one
`#[doc(hidden)] pub mod internal`. `Session`, `Answer`, `Cancel`, `Reader` and `WcolError` are what
we promise to keep.

## One boundary, several readers

`Query::rows` (branch `node-package`, `rust/wcol/src/query.rs`) gives the columns with their types
once, and then each batch by value, a vector a column. That one shape serves every reader. Node's
rows take each value by row. Node's typed arrays and Arrow take the vectors as they are. JSON is
written inside the root task today, from the same rows, and need not move.

Arrow needs five things from it. The first three are there already:

- Columns **by value**, text as one vector of offsets and one of bytes. This is what makes numbers
  and text free of copies.
- A type for each column that keeps what Arrow must say: 32 or 64 bits, a DECIMAL's digits and
  scale, a time's unit, whether it is UTC, UUID.
- Names and types **before** the first batch, never from the values.
- **Missing: one check of TIME.** A TIME outside the day is refused by JSON and passed on by the
  prototype. The boundary should refuse it once, for all readers.
- **Missing, if you choose 2(c) below: a type for bytes** apart from text. Node would use it too.

`Query::rows` pushes batches to a function. Arrow's iterator and C stream pull them. So `Answer`
runs the query on a thread of its own with a channel of two batches between them. That is the
only machinery Arrow adds.

## Arrow out

| WCOL | Arrow | Copied? |
|---|---|---|
| INT64 and COUNT, DOUBLE and AVG | Int64, Float64 | no |
| Text | Utf8 | no, but its UTF-8 is checked |
| INT32, DATE, TIME in milliseconds | Int32, Date32, Time32 | yes, narrowed |
| TIME, TIMESTAMP | Time64, Timestamp of the same unit, `"UTC"` where it is | no |
| FLOAT | Float32 | only where it was widened on the way |
| BOOLEAN | Boolean | yes, to bits |
| DECIMAL, its SUM | Decimal128(p, s), Decimal128(38, s) | yes, widened |
| AVG of a DECIMAL | Float64, divided by 10^s | no |
| UUID | FixedSizeBinary(16), named `arrow.uuid` | yes |
| SUM of integers | see decision 1 | |
| NULLs | a bit a row, none if there are none | yes, packed |

A column's type never depends on its values, the same rule as in the Node package.

**Streaming.** Rows without `ORDER BY` go out as they are made. If the reader is slow, the query
waits. A full sort or a last aggregation is held at the root first, inside the budget, and then
goes out in batches. A query with subqueries runs those before `query` returns. This is how it is
built; memory under a slow reader was not measured.

**Measured, correctness.** Every answer was compared with the JSON answer, value for value, read
with Arrow's own accessors:

| Cases | Equal | Refused by both | Refused by Arrow alone | Different |
|---|--:|--:|--:|--:|
| 886 feature cases | 762 | 122 | 2 | 0 |
| 300 over each DuckDB type, with NULLs | 209 | 87 | 4 | 0 |
| 4,973 over 295 DuckDB test files | 3,518 | 1,409 | 20 | 26 |

- The first 6 refused by Arrow alone are integer sums past 64 bits (decision 1). The other 20 are
  text that is not UTF-8 (decision 2).
- Of the 26, 14 are TIME columns marked UTC, a mark Arrow has no place for. 10 are the invalid
  TIMEs above. 2 are dates in the year 5 million, which Arrow holds correctly and the test's
  calendar cannot print.
- FLOAT and nanosecond columns had 8 cases of their own, all equal. An existing test found a bug
  the cases missed, a late read that picks no rows. The shared boundary cannot have it.

**Measured, cost.** Millions of instructions for the whole query, on one thread, over 500,000 rows
of ClickBench's hits (cachegrind, arm64):

| Answer | WCOL's rows | Arrow | C stream | JSON |
|---|--:|--:|--:|--:|
| 6 columns, two of long text | 1,182 | 1,385 | 1,449 | 9,129 |
| 7 columns of numbers | 512 | 548 | 554 | 1,904 |
| 50,168 groups | 222 | 224 | | 332 |

So Arrow adds 1 to 17% to the rows, and the same answer as JSON costs 1.5 to 6.6 times as much.
Checking UTF-8 is most of what text costs: with the standard library's check the first row was
2,341, so the prototype uses `simdutf8`, with one `unsafe` block.

## Arrow in

A Parquet footer tells the planner things that Arrow batches do not say. What we do for each:

| The planner wants | From Arrow batches | Without it |
|---|---|---|
| Rows, NULLs, bytes a column | exact | |
| Row groups to share | 131,072 rows each, cut without copying | |
| Least and greatest values | none | no group is skipped; MIN and MAX scan |
| Distinct values | none | plans for as many groups as rows, so may start more reducers than it needs |

A dictionary's entries do bound its column's distinct values. Using that is a small later step.

**Read in place:** Int32, Int64, floats, Date32, Time, Timestamp, Utf8 with its offsets, and the
keys of `Dictionary(Int32, Utf8)`. Slices work, as offsets are part of what is lent.
**Copied once, as the table is made:** a byte a row for a column that has NULLs, booleans, 8 and
16 bit integers, decimals, and a dictionary's entries. A key under a NULL may be any number, so it
is replaced.
**Refused for now:** views, large text, other dictionary keys, 32 and 64 bit unsigned integers,
UUID, Decimal past 18 digits, lists and structs.

**Who owns the memory.** The session holds the caller's buffers by reference count until it and
its queries are gone. **Measured:** the count falls back after a dropped answer. The caller's
bytes should not count against the budget, as WCOL neither made them nor can free them. The bytes
WCOL copies should. The prototype counts neither.

**Measured, correctness.** Each case ran over a Parquet file and over the same rows held as Arrow,
cut at odd offsets, with every other text column a dictionary and wild keys under NULLs:

- 812 of the 886 feature cases, over 50,000 rows of hits. 700 agree (2 of them only in their
  number of rows, as a `LIMIT` may keep any of its ties) and 110 are refused both ways. 2 differ:
  one floating sum in its last digit, as its rows add up in another order, and the refusal below.
  WCOL does not read the whole file of the other 74.
- 203 cases over each type with NULLs: 173 agree, 30 are refused both ways.

**Measured, cost** in millions of instructions, making the table included (8 in each):

| Query | Over Arrow | Over Parquet |
|---|--:|--:|
| Group by an INT32, one SUM | 48 | 36 |
| Two filters, one `LIKE` | 65 | 171 |
| Group by text | 71 | 71 |
| MIN, MAX and AVG, no key | 33 | 53 |

**Known gap.** The prototype sizes a scan of Arrow as if it were a Parquet scanner. So it refused
one sort of long text that the same rows in Parquet answer: the scan asked for 5.1 MB and had 4.2.
The CSV work gives each kind of input its own size, which should fix this.

**The CSV work's shape fits.** Its `TableFile`, `ScanInput` and `Input` each gain an `Arrow` kind.
Two things differ from a file. A table in memory cannot travel in a program's bytes, so the host
hands it over beside the program, as it hands a file over today. And its statistics are better than
a CSV's, so `COUNT(*)` needs no scan.

## The boundary

| | Three `arrow` crates | All of `arrow` | C interface by hand |
|---|---|---|---|
| New crates in the tree | 23, with `simdutf8` (**measured**) | many more | 0 |
| Program size | +0.46 MB on 4.0 MB; +0.56 MB with input and the C stream (**measured**) | more | small |
| Compiler CPU, clean release build | about 1.4 times (**measured**, on a busy machine) | more | none |
| Unsafe code of ours | 1 block | 1 block | several hundred lines (expected) |
| Works with another Arrow version | through the C stream | through the C stream | yes |

I would take the first. The [C data interface](https://arrow.apache.org/docs/format/CDataInterface.html)
is small and frozen, but by hand we would own its release callbacks and lifetimes. The saving is
for people who turn the feature on, and they want these crates anyway.

The `arrow` crates make a major release about every three months (60.2 is current), so a Rust user
must match our version. The C stream is the way round it, and costs 1 to 5% more. `arrow-ipc`, for
files and sockets, can wait until someone asks.

**The Wasm builds.** Neither depends on `wcol`, and no Arrow crate is in either tree. So output as
recommended cannot change them. **Measured:** the prototype also edits shared crates, and that did
change them: the coordinator's grew by 109 bytes for output, and with input both were about 400
bytes smaller than `main`'s. No Arrow code is in them. Moving shared code is enough to do it.
**Expected:** after the CSV work, Arrow's own lines in shared crates are all behind a feature, and
the sizes stay as they are.

## Who it is for

- **Rust programs** get the API above. It copies what is good in
  [DuckDB's crate](https://docs.rs/duckdb/latest/duckdb/struct.Statement.html) (a streaming answer)
  and [DataFusion](https://docs.rs/datafusion/latest/datafusion/execution/context/struct.SessionContext.html)
  (a table by name, from a file or from batches).
- **Python** needs one method,
  [`__arrow_c_stream__`](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html).
  `pyarrow`, Polars and DuckDB read it, and the same method on their tables is our input. So we
  need not depend on `pyarrow`, as chDB does. **Expected:** a few hundred lines with `pyo3`, plus
  the wheels. Not tried.
- **Node** needs nothing from Arrow. When it wants it, `arrow-ipc` is the way in, as the
  JavaScript library reads IPC and not the C stream.

One thing for any add-on, Node's too: **measured**, a native shared library with WCOL inside
exports 42 of our Wasm functions (`wcs_*`, `wcol_*`). They should be exported on Wasm alone.

**Before a crate could be published:** it needs a name, as `wcol` is taken. The six `wcol-*` crates
it uses go out with it, each with a version (their names were free on 2026-12-23, and three say
`publish = false`). The `native` feature brings `mimalloc`, and a library must leave the allocator
to its program. And each new Arrow major would be a breaking change of ours.

## Decisions for you

1. **A SUM of integers in Arrow.** (a) Int64, and an error past 64 bits, as the prototype does.
   (b) Always Decimal128(38, 0), which is what DuckDB gives. (c) Float64, not exact. *I would take
   (b): always exact, one type, no query refused. It is slower to use in pandas.*
2. **Text that is not UTF-8.** (a) An error that names the column. (b) Replace the bad bytes.
   (c) Binary for columns the file does not call text. *I would take (c), with (a) for the rest.*
3. **Which first.** (a) Output, then input. (b) Both at once. (c) Wait for a user to ask. *(a),
   once the Node work is in.*
4. **Publishing.** (a) A git dependency for now. (b) crates.io under another name. *(a).*
5. **Python.** (a) After output lands. (b) Not planned. *(a): I expect most Arrow users there.*
6. **TIME marked UTC.** (a) Drop the mark. (b) Keep it in the field's metadata. *(a), and say so.*

## State it adds

The `Answer` owns a stop flag, set from another thread mid-run, and a channel of two batches, as the
query must wait for its reader. The root's sink owns the bytes of a frame not yet whole. A scan's
task owns its place in a held table, as a scan stops and goes on.
