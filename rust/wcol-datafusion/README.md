# WCOL beside DataFusion

One line gives a [DataFusion](https://datafusion.apache.org) 56 session whose queries over Parquet
files have a part of them done by [WCOL](https://wcol.dev), where WCOL is faster at it. The tables
are DataFusion's, and so are the types, names and values of an answer.

```rust,no_run
use datafusion::error::Result;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use wcol_datafusion::accelerated;

#[tokio::main]
async fn main() -> Result<()> {
    let context = accelerated(SessionContext::new()); // the one line
    let options = ParquetReadOptions::default();
    context.register_parquet("hits", "hits.parquet", options).await?;
    let sql = r#"SELECT "URL", COUNT(*) AS c FROM hits GROUP BY "URL" ORDER BY c DESC LIMIT 10"#;
    context.sql(sql).await?.show().await
}
```

It needs Rust 1.95, as DataFusion 56 does, and builds with the same C compiler for ZSTD. Two things
to know as you try it:

- **`EXPLAIN` shows WCOL's part as `WcolExec`.** Where there is none, `EXPLAIN VERBOSE` says why.
- **Tables under 3 million rows stay with DataFusion.** WCOL takes longer to start on them than it
  wins. Some kinds of query stay up to 10 or 30 million.

## What to expect

ClickBench's queries over one file of 10 million rows, with 4 threads, each against the better of
DataFusion with its filters pushed down and without. The ranges are from the slowest query to the
fastest, on an AMD EPYC 7763 and an Arm Neoverse-N2, with mimalloc and with the system's allocator:

| WCOL does | Times faster |
| --- | --- |
| The first groups by the greatest count or the least keys, with `COUNT`, `MIN` or `MAX` | 0.9 to 9.4 |
| The same, with `SUM` or `AVG` of a text's `length` too | 1.2 to 1.7 |
| The first rows by an order, with a filter | 1.2 to 3.3 |
| `COUNT(DISTINCT)` of a whole table or what a filter keeps | 1.0 to 1.5 |
| `COUNT`, `MIN` or `MAX` of what a filter keeps | 1.1 to 1.9 |

DataFusion does the rest as before. Where it helps less, or not at all:

- **Many files.** Over the same rows in 98 files, ClickBench as a whole was 1.16 to 1.22 times
  faster, where it was 1.37 to 1.47 over one, and the worst queries were slower, at 0.79 to 0.84. A
  table of more than 100 files stays with DataFusion.
- **The first groups by another order,** such as the latest `MAX` or the least count, stay with
  DataFusion, and so do more than 1,010 of them.
- **Joins, windows and decimals** stay with DataFusion, and so do most sums and averages. Of TPC-H,
  WCOL does nothing.
- **Files that are not on this machine's disk,** are partitioned by folders or are encrypted stay
  too.

WCOL takes up to half of what the session's memory pool has left, has threads of its own beside
DataFusion's, and writes to temporary files (`TMPDIR`) past its memory. If it refuses a query as it
runs, DataFusion runs it from the start.

[The guide](https://github.com/davidgtonge/wcol/blob/main/docs/datafusion.md) has every limit, how
the figures were measured, and how to measure your own.

## The other way round

- **`WcolTable`** makes a query in WCOL's SQL a table of DataFusion's.
- **`arrow_table`** makes what a DataFusion query gives a table of WCOL's.

Both take and give types of WCOL's, which are in this crate as `wcol_datafusion::wcol`.

## Build settings

- **On x86-64,** build with `RUSTFLAGS="-C target-cpu=x86-64-v3"`, or `native`, if your machines
  have AVX2. WCOL runs without, but not as fast. The figures above are with `native`.
- **Do not set `lto = "off"`.** WCOL is many small crates, and some queries then take three times as
  long.

| Feature | What WCOL reads with it | |
| --- | --- | --- |
| `zstd` | Parquet's ZSTD pages | on by default |
| `gzip` | Parquet's GZIP pages | off |

Files compressed as it does not read are DataFusion's, and no faster. It always reads Snappy.

## Versions

A version of this crate is for one major version of DataFusion, this one for 56. The crates it is
built on, `wcol-exec` and the like, are internal: they promise nothing, so use what this one gives.
