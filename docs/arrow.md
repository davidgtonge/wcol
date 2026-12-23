# WCOL in a Rust program, with Arrow out

The `wcol` crate answers SQL over Parquet and CSV files as [Arrow](https://arrow.apache.org)
record batches, inside your program. It is behind the cargo feature `arrow`, which is off by
default. It is native only, and new: its names may still change.

It is not on crates.io. The crate called `wcol` there is another project. Depend on the repository,
at a commit of your choice:

```toml
[dependencies]
wcol = { git = "https://github.com/davidgtonge/wcol", rev = "...", features = ["arrow"] }
arrow-array = "60.2"
```

Your build settings apply, not the repository's. WCOL's own programs are built with
`lto = "fat"` and `codegen-units = 1`, and on x86-64 with `-C target-cpu=x86-64-v3`, which are
worth having where speed matters.

## Ask a query

```rust
use std::sync::{atomic::AtomicBool, Arc};

use arrow_array::RecordBatchReader;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::run_native::Threads;

let table = Table {
    name: "hits".into(),
    files: vec!["hits.parquet".into()],
    types: Vec::new(),
    uncut: false,
};
let query = Query {
    tables: Arc::new(Tables::open(vec![table])?),
    sql: "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL".into(),
    limits: Limits { scans: 8, memory: 4 << 30 },
};
let stop = Arc::new(AtomicBool::new(false));

let answer = query.record_batches(Threads::new(8), Arc::clone(&stop))?;
println!("{}", answer.schema());
for batch in answer {
    println!("{} rows", batch?.num_rows());
}
```

- **A query may join tables.** Give `Tables::open` each of them, and each all its files. Later
  queries can share the same `Tables`, which keeps the files open and their footers read.
- **It streams.** Batches come as they are made, each of at most 65,536 rows or about 4 MiB, less
  if `memory` is small. Only the last of each scan is much smaller. The query makes at most two a
  thread ahead of you, then waits. What it holds, those batches included, stays within `memory`.
  The ones you keep are on top.
- **Rows have an order only if the query gives them one.** Without an `ORDER BY`, several threads
  hand over batches as they finish them.
- **`record_batches` returns once the columns are known.** A query with a subquery runs that
  first.
- **To cancel**, set `stop` from any thread. The answer gives the batches already made, then an
  error. Give each query a flag of its own.
- **To stop early**, drop the answer. Its threads and temporary files are gone when the drop
  returns.
- **An error** is the answer's last item, an `ArrowError::ExternalError` that holds WCOL's own
  `WcolError`.

For Python, C, or another version of the `arrow` crates, pass the answer on through Arrow's
[C stream interface](https://arrow.apache.org/docs/format/CStreamInterface.html):

```rust
let stream = arrow_array::ffi_stream::FFI_ArrowArrayStream::new(Box::new(answer));
```

## Types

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

The feature adds 25 crates to the build. Without it there are none.

## Next

- **Arrow in:** record batches as a table that a query reads where they are. It follows the CSV
  source, as one more kind of scan input.
- **Python:** a package whose answers have `__arrow_c_stream__`, which `pyarrow`, Polars and DuckDB
  read. It follows Arrow in.
