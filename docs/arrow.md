# WCOL in a Rust program, with Arrow in and out

The `wcol` crate answers SQL inside your program, over Parquet and CSV files and over
[Arrow](https://arrow.apache.org) tables you hold in memory, and hands the answers over as Arrow. It
is native only, and new: its names may still change.

On crates.io it is [`wcol-engine`](https://crates.io/crates/wcol-engine), as the crate called `wcol`
there is another project. Your code still says `use wcol::`. Leave its default features out: they are
for the `wcol` command.

```toml
[dependencies]
wcol-engine = { version = "0.4", default-features = false, features = ["zstd"] }
```

It needs Rust 1.94.

## Choose what you compile

| Feature | What it adds | Crates |
|---|---|--:|
| none | SQL over Parquet files with Snappy pages or none, and Arrow's C interface | 21 |
| `zstd` | Parquet's ZSTD pages. Needs a C compiler | +6 |
| `gzip` | Parquet's GZIP pages | +4 |
| `csv` | CSV files | 0 |
| `vortex` | [Vortex files](vortex.md) | +6 |
| the crate `wcol-arrow` | Tables and answers as the `arrow` crates' `RecordBatch` | +28 |

**You do not need `wcol-arrow` to use Arrow.** `wcol` alone gives an answer as an
`ArrowArrayStream`, the
[C struct](https://arrow.apache.org/docs/format/CStreamInterface.html) that every version of every
Arrow library reads. Add [`wcol-arrow`](https://crates.io/crates/wcol-arrow), in the same version, if
your program has version 60 of those crates already, or if you would rather write no `unsafe`.
Neither way copies more than the other.

`wcol` with no feature has no procedural macro in it, nor C to compile, which is much of what makes
Rust slow to build. `tests/architecture.test.ts` keeps it so.

Your build settings apply, not the repository's. WCOL's own programs are built with
`lto = "fat"` and `codegen-units = 1`, and on x86-64 with `-C target-cpu=x86-64-v3`, which are
worth having where speed matters: with both of the first two, ClickBench's queries take 0.95 to 0.96
of the time that Cargo's own release settings give, and with `codegen-units = 1` alone 0.96 to 0.97.
Do not set `lto = "off"`: WCOL is many small crates, and some queries then take three times as long.

## Ask a query

```rust,no_run
use std::error::Error;
use std::sync::{atomic::AtomicBool, Arc};

use arrow_array::RecordBatchReader;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::Threads;

fn main() -> Result<(), Box<dyn Error>> {
    let table = Table::new("hits", vec!["hits.parquet".into()]);
    let tables = Arc::new(Tables::open(vec![table])?);
    let by_url = "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL";
    let query = Query::new(tables, by_url, Limits::new(8, 4 << 30));
    let stop = Arc::new(AtomicBool::new(false));

    let answer = wcol_arrow::record_batches(query, Threads::new(8), Arc::clone(&stop))?;
    println!("{}", answer.schema());
    for batch in answer {
        println!("{} rows", batch?.num_rows());
    }
    Ok(())
}
```

Two methods of the query do the same with `wcol` alone:

- **`query.arrow_stream(threads, stop)`** gives the C stream. Any version of `arrow-array` with its
  feature `ffi` reads it, as do pyarrow, Polars and DuckDB:

  ```rust,no_run
  use std::sync::{atomic::AtomicBool, Arc};

  use arrow_array::ffi_stream::RecordBatchStreamReader;
  use wcol::{query::Query, Threads};

  type Answer = Result<RecordBatchStreamReader, Box<dyn std::error::Error>>;

  fn read(query: Query, stop: Arc<AtomicBool>) -> Answer {
      let mut stream = query.arrow_stream(Threads::new(8), stop)?;
      // SAFETY: both are Arrow's C struct `ArrowArrayStream`, and this one is live.
      Ok(unsafe { RecordBatchStreamReader::from_raw((&raw mut stream).cast()) }?)
  }
  ```

- **`query.answer(threads, stop, make)`** gives each batch as `make` makes it of WCOL's own vectors
  (`wcol::query::Batch`), with no Arrow at all.

However you ask:

- **A query may join tables.** Give `Tables::open` each of them, and each all its files. Later
  queries can share the same `Tables`, which keeps the files open and their footers read.
- **It streams.** Batches come as they are made, each of at most 65,536 rows or about 4 MiB, less
  if `memory` is small. Only the last of each scan is much smaller. Each task that
  hands them over, which is one if the rows have an order, gets at most two ahead of you, then
  waits. What the query holds, those batches included, stays within `memory`. The ones you keep
  are on top.
- **Rows have an order only if the query gives them one.** Without an `ORDER BY`, several threads
  hand over batches as they finish them.
- **Each of them returns once the columns are known.** A query with a subquery runs that
  first.
- **To cancel**, set `stop` from any thread. The answer gives the batches already made, then an
  error. Give each query a flag of its own.
- **To stop early**, drop the answer. Its threads and temporary files are gone when the drop
  returns.
- **An error** is the answer's last item. `wcol-arrow` gives an `ArrowError::ExternalError` that
  holds WCOL's own `WcolError`, and the C stream its message.
- **An error has a class,** by which a program can choose what to do: `wcol::ErrorClass`.

  ```rust
  use wcol::{ErrorClass, WcolError};

  fn is_worth_another_try(why: &WcolError) -> bool {
      match why.class() {
          ErrorClass::BadInput => false, // The SQL or the data is wrong.
          ErrorClass::Refused => false,  // WCOL does not do this, or not within its limits.
          ErrorClass::Retryable => true, // As after a failed read.
          ErrorClass::Bug => false,      // WCOL's own mistake.
      }
  }
  ```

  Of an `ArrowError::ExternalError(why)`, `why.downcast_ref::<wcol::WcolError>()` is the error.

Python has [a package](python.md) of its own, a program that uses DataFusion [a crate](datafusion.md),
and Node.js [a package](../nodejs/README.md#as-arrow) that gives an answer as Arrow's IPC stream.

## Query your own record batches

```rust,no_run
use arrow_array::RecordBatchReader;
use wcol::query::{Table, Tables};
use wcol::WcolResult;

/// `files`, and `batches`, read to their end, as the table `orders`.
fn tables(files: Vec<Table>, batches: impl RecordBatchReader) -> WcolResult<Tables> {
    let orders = wcol_arrow::table(batches)?;
    Tables::open(files)?.with_arrow("orders", orders)
}
```

`files` may be empty, and a query may join the two kinds. With `wcol` alone, give
`ArrowTable::read` a C stream, taken over from any Arrow library by `ArrowArrayStream::from_raw`.

- **Nothing is copied as the table is made.** WCOL holds your arrays, and lets them go when the last
  `Tables` or query that has them does. They are not part of a query's `memory`.
- **Scans read 32-bit signed and 64-bit numbers, floats, dates, times and text where they lie.** The
  rest is converted a batch at a time and not kept: NULLs, which Arrow has as bits, booleans,
  integers of other widths, decimals, where each text of a dictionary is, and the text of views.
- **Each batch must have the columns the reader's schema says.** One that does not is refused, as
  is a NULL where that schema says there is none. An error of the reader's own is what `table`
  returns.
- **It has no statistics,** so a filter reads every row of its columns, where in a Parquet file it
  may skip some.

| Arrow | WCOL |
|---|---|
| Boolean, Int8 to Int64, UInt8 to UInt64, Float32, Float64 | The same values. A UInt64 past 2^63 fails the query that reads it |
| Utf8, LargeUtf8, Utf8View, and dictionaries of them | Text |
| Binary, LargeBinary, BinaryView, FixedSizeBinary, and dictionaries of them | Bytes, or a UUID if marked `arrow.uuid` |
| Decimal128 of at most 18 digits | DECIMAL |
| Date32, Time32 in ms, Time64, Timestamp | DATE, TIME, TIMESTAMP. A zone's instants are shown in UTC |

A column of any other type, such as a list, a struct or a wider decimal, is refused when a query
reads it, and the table's other columns are not affected. So the sum of integers that one
query answers, a Decimal128(38, 0), is not yet a column another can read: cast it first. A value may
be at most 256 MiB, and a row of an answer 64 KiB, as from any table.

## Types of an answer

A column's type follows from the query, how WCOL computes it, and the file's schema, never from the
values. Any column may hold NULL.

| WCOL | Arrow |
|---|---|
| INTEGER | Int32 |
| BIGINT, `COUNT` | Int64 |
| `SUM` of integers | Decimal128(38, 0) |
| DECIMAL(p, s); its `SUM` | Decimal128(p, s); Decimal128(38, s) |
| Arithmetic on DECIMALs; with a `SUM` in it | Decimal128(19, s); Decimal128(38, s) |
| FLOAT; DOUBLE, any `AVG`, any quotient | Float32; Float64 |
| BOOLEAN | Boolean |
| Text | Utf8 |
| A column of bytes that the file does not call text | Binary |
| UUID | FixedSizeBinary(16), marked `arrow.uuid` |
| DATE | Date32 |
| TIME, in ms; in µs or ns | Time32; Time64 |
| TIMESTAMP | Timestamp of the same unit, with the zone `UTC` if the file says so |

- **A sum of integers is a decimal**, so that it is exact however large it grows. If you want a
  number that is quicker to work with, ask for `CAST(SUM(x) AS DOUBLE)`.
- **Text that is not UTF-8 is an error** that names the column.
- **A TIME marked UTC loses the mark.** Arrow has no place for it.

## Cost

In millions of instructions for the whole query, on one thread, over 500,000 rows of ClickBench's
hits (cachegrind, arm64):

| Answer | WCOL's own rows | Arrow | C stream | JSON |
|---|--:|--:|--:|--:|
| 6 columns, two of long text | 1,195 | 1,403 | 1,467 | 9,213 |
| 7 columns of numbers | 513 | 529 | 534 | 1,939 |
| `COUNT(*)` of 34,565 groups | 115 | 115 | 115 | 145 |

64-bit numbers and text are handed over without a copy. Most of what Arrow adds is the check that
text is UTF-8.

These were measured before `record_batches` took its batches from the C interface.

## Next

- **Arrow in for Python**, over the same C stream.
- **Wide decimals** as columns that a query reads.
