# WCOL beside DataFusion

The crate `wcol-datafusion` lets a program that uses [DataFusion](https://datafusion.apache.org)
have WCOL do parts of its queries. DataFusion's own tables of Parquet files can be [made
faster](#datafusions-own-tables-made-faster), a WCOL query can be a table there, and what DataFusion
gives can be a table of WCOL's. Batches go between them as Arrow, without a copy.

It is [on crates.io](https://crates.io/crates/wcol-datafusion), for DataFusion 56, which needs Rust
1.95. Like `wcol`, it is new: its names may still change.

```toml
[dependencies]
wcol-datafusion = "0.4"
```

To a program that has DataFusion already it adds WCOL's own crates and three small ones. WCOL itself
is in it, as `wcol_datafusion::wcol`.

## DataFusion's own tables, made faster

`accelerated` gives a session whose queries over Parquet files are DataFusion's as before, but for
the parts that WCOL is faster at, which WCOL does. The tables are DataFusion's, and so are the
types, names and values of an answer:

```rust,no_run
use datafusion::error::Result;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionContext};
use wcol_datafusion::accelerated;

async fn most_seen() -> Result<DataFrame> {
    let context = accelerated(SessionContext::new());
    let options = ParquetReadOptions::default();
    context.register_parquet("hits", "hits.parquet", options).await?;
    let sql = r#"SELECT "URL", COUNT(*) AS c FROM hits GROUP BY "URL" ORDER BY c DESC LIMIT 10"#;
    context.sql(sql).await
}
```

A program with a query planner of its own puts `Accelerator::around` it.

At most one part of a query is WCOL's: the first from the top that is of a kind it is faster at.
ClickBench has these, over 10 million rows with 4 threads. "Times faster" is against the better of
DataFusion with its filters pushed down and without, from the slowest query to the fastest, on an
AMD EPYC 7763 and an Arm Neoverse-N2, each with [mimalloc](https://crates.io/crates/mimalloc) and
with the system's allocator:

| Kind that WCOL does | ClickBench's | EPYC, mimalloc | EPYC, system | Neoverse, mimalloc | Neoverse, system |
| --- | --- | --- | --- | --- | --- |
| The first groups [that it cuts short](#the-first-groups), with `COUNT`, `MIN`, `MAX` or, but by one key of 16 bits or fewer, no aggregate | Q12, Q14 to Q18, Q21, Q33 to Q40, Q42 | 1.0 to 9.4 | 0.9 to 7.0 | 1.1 to 9.4 | 1.0 to 5.6 |
| The same, with `SUM` or `AVG` of a text's `length` too | Q27, Q28 | 1.6 to 1.7 | 1.6 to 1.7 | 1.2 to 1.7 | 1.2 to 1.6 |
| The first rows by an order, with a filter | Q23 to Q26 | 1.3 to 3.2 | 1.2 to 3.1 | 1.5 to 3.3 | 1.6 to 3.3 |
| `COUNT(DISTINCT)` of a whole table or what a filter keeps | Q4, Q5 | 1.3 | 1.1 to 1.4 | 1.2 to 1.5 | 1.0 to 1.4 |
| `COUNT`, `MIN` or `MAX` of what a filter keeps | Q1, Q20 | 1.3 to 1.8 | 1.1 to 1.7 | 1.8 to 1.9 | 1.4 to 1.8 |

These are WCOL's from 30 million rows. The figures are for 30 and 100 million, on an Intel Xeon
Platinum 8573C and a Neoverse-V3:

| Kind that WCOL does over a larger table | ClickBench's | Rows | Xeon, mimalloc | Xeon, system | Neoverse, mimalloc | Neoverse, system |
| --- | --- | --- | --- | --- | --- | --- |
| The first groups that it cuts short, with `COUNT(DISTINCT)` | Q8 to Q11, Q13, Q22 | 30M | 1.1 to 1.6 | 1.0 to 1.7 | 1.4 to 1.7 | 1.2 to 1.8 |
| | | 100M | 1.1 to 1.5 | 1.1 to 1.7 | 1.2 to 1.5 | 1.2 to 1.7 |
| The first groups by one key of 16 bits or fewer, with `COUNT`, `MIN` or `MAX` | Q7 | 30M | 1.1 | 1.1 | 1.6 | 1.5 |
| | | 100M | 1.3 | 1.3 | 2.2 | 2.3 |
| `SUM` or `AVG` of a whole table | Q2, Q3, Q29 | 30M | 1.1 to 1.2 | 1.1 to 1.2 | 1.2 to 1.4 | 1.2 to 1.3 |
| | | 100M | 1.2 to 1.3 | 1.2 to 1.3 | 1.2 to 1.5 | 1.2 to 1.4 |

These stay with DataFusion at any size. The figures are what WCOL would be on the same two, with
either allocator:

| Kind that WCOL does not do | ClickBench's | 10M rows | 100M rows |
| --- | --- | --- | --- |
| The first groups that it does not cut short | Q41 | 1.0 to 1.1 | not measured |
| The first groups that it cuts short, with any other `SUM` or `AVG` | Q30 to Q32 | 0.8 to 1.4 | 0.6 to 1.4 |
| The first groups by one key of 16 bits or fewer, with a `SUM`, `AVG` or `COUNT(DISTINCT)`, or with no aggregate | none | not measured | not measured |
| `COUNT`, `MIN` or `MAX` of a whole table | Q0, Q6 | 0.6 to 0.8 | 0.5 to 0.8 |
| `SUM` or `AVG` of what a filter keeps | none | not measured | not measured |
| The first rows by an order of a whole table | none | not measured | not measured |
| Groups without a `LIMIT` or an order | none | not measured | not measured |

<a id="the-first-groups"></a>**Which of the first groups it cuts short.** Each thread of WCOL's that groups hands over its own
first ones alone, where the query asks for

- those of the greatest `COUNT`, and among equals those of the least keys,
- those of the least keys,
- any of them, and it has an aggregate other than `COUNT(DISTINCT)`, or
- by any order, those with `HAVING COUNT(*) >= 100` or more,

and for no more than 1,010 of them, with no other `HAVING`. By any other order, such as the latest
`MAX`, the least count or the greatest key, one thread is handed every group. Over 10 and 30 million
rows, on an Intel Xeon 6975P-C and a Neoverse-N2, that took 1.3 to 5 times as long as DataFusion for
millions of groups, and 0.6 to 1.05 times for thousands. How many there are is not known before, so
DataFusion does them all. It also does a `DISTINCT` with a `LIMIT` and no order, as it stops reading
once it has enough.

**Over many files WCOL wins less.** All of these are for a table of one file. Over the same 10
million rows in 98 files, WCOL was 1.16 times faster over ClickBench by geometric mean on a Xeon
6975P-C and 1.22 times on a Neoverse-N2, where it was 1.37 and 1.47 times over one: DataFusion gains
more from files than WCOL does. The largest losses on the Xeon were on Q42, Q41 and Q39, at 0.79 to
0.84 times. Over 4 files it was 1.39 times faster on an EPYC 7763 and 1.54 on a Neoverse-V3. A scan
that has read its files takes others', but not in a table of so many row groups that the list of
them would take over 1 MiB a scan, nor with under 64 MiB for each scan: a scan whose files hold none
of the first rows by a time then reads many to find that out, and Q24 and Q26 took about three times
as long as DataFusion.

- **The least gained is on Q14:** 1.03 times faster on the EPYC with mimalloc, and 0.92 with the
  system's allocator. The short queries, Q36 to Q42, take up to 2.1 times the CPU time of DataFusion
  there, which reads their few row groups on fewer threads.
- **A small table stays with DataFusion:** under 3 million rows, under 10 million for a
  `COUNT(DISTINCT)` of a whole table or what a filter keeps, and under 30 million for the kinds of
  the second table, some of whose queries take up to 1.7 times as long at 10 million. Opening WCOL's
  scans takes longer there than it wins. DataFusion knows the rows from the files' footers before
  either plans, and `EXPLAIN VERBOSE` says how many there are. A session that collects no statistics
  does not know, so WCOL does its small tables too, and may be slower.
- **From 3 to 5 million rows WCOL is 1.5 to 1.8 times faster,** by geometric mean of the 11 queries
  timed there that it is given, on the Xeon and the Neoverse. With the system's allocator three may
  still lose: Q1 took up to 1.2 times as long, and Q12 and Q21 up to 1.04. Of the
  `COUNT(DISTINCT)`s, Q5 won there and Q4 took up to 1.5 times as long.
- **A `COUNT(DISTINCT)` by groups may take more CPU time** at 30 million rows, while it ends sooner:
  Q9 to Q11 take up to 1.2 times that of DataFusion. At 100 million they take at most 1.1 times.
- **mimalloc makes both faster, and WCOL by more.** The 43 queries together take DataFusion 12 to
  15% less time with it than with the system's allocator, and 13 to 17% less with WCOL beside it. On
  the smallest tables that WCOL does, it matters more.
- **Planning takes about a millisecond more** for a short query, and up to four for one that reads
  every row group of a large file: WCOL plans its part, and DataFusion the same one to stand by.
- **What WCOL can do:** `GROUP BY`, `HAVING`, and `ORDER BY` with a `LIMIT`, with `COUNT`,
  `COUNT(DISTINCT)`, `MIN`, `MAX`, `SUM` of `INTEGER` and `AVG` of `INTEGER` and `BIGINT`. Keys and
  arguments may be columns, constants, `length`, `date_trunc` and `extract` from a year to a minute,
  `CASE`, small integers added or taken away, and `regexp_replace` with a constant pattern and no
  flags.
- **What it may answer otherwise stays with DataFusion:** joins, windows, `ROLLUP`, other functions,
  keys, `MIN`, `MAX` and orders of floats, and a `COUNT(DISTINCT)` beside only `COUNT`, `SUM`, `MIN`
  or `MAX`. A `SUM` of `BIGINT` does too: past `BIGINT`, DataFusion's wraps around and WCOL's does
  not. So does a grouping whose filter is one that [a scan does not take](#a-wcol-query-as-a-table).
  Patterns with `\w`, `\d`, `\s` or `\b` stay too: they match all of Unicode there, and ASCII in
  WCOL.
- **Tables that stay:** a table with partition columns, encrypted files, files not on this machine's
  disk, or files whose columns differ from each other's. So does a column whose name has capitals
  where the file's does not, or the other way round. So does an integer declared narrower than its
  file says that it is. So do columns of unsigned integers, decimals,
  lists, bytes, and timestamps but those of microseconds without a time zone.
- **Files compressed as WCOL was not built to read stay too.** It reads Snappy always, ZSTD with
  the feature `zstd`, which is on by default, and gzip with `gzip`. DataFusion reads both, so without
  the features these files are just no faster.
- **What DataFusion answers without reading the whole table stays,** such as the first rows by the
  order that the table is declared to be in.
- **Joins are planned as without WCOL.** DataFusion is told of WCOL's part what it would know of its
  own, so it holds the same side of a join in memory.
- **It is decided as a query is planned.** `EXPLAIN` shows WCOL's part as `WcolExec`, with its SQL,
  and `EXPLAIN VERBOSE` says why there is none.
- **Text that is not UTF-8,** which Parquet does not allow, fails in DataFusion. WCOL does not look
  for it where it only counts, groups or matches, and does so by the bytes.
- **What WCOL refuses as it runs, DataFusion does.** No plan can tell how long a text is, or how
  much memory is left. WCOL refuses a query if the keys of a group are together longer than 64 KiB,
  if a row of the first rows by an order is, with what it is ordered by, if a `MIN` or `MAX` of text
  is longer than 16 KiB (less in a query of more than three of them), or if it needs more memory than it is given. Then DataFusion's own plan of
  the part runs, from the start, and `EXPLAIN ANALYZE` says so with WCOL's reason, as
  `wcol_refused`. The query takes the time of both, so leave a `GROUP BY` of whole documents to a
  session without WCOL. Any other error of WCOL's is the query's, and so is any after its first
  rows.
- **A table of more than 100 files stays too.** WCOL has each file open for as long as it reads the
  table, and up to 100 between queries, out of those that your program may have open. macOS lets a
  program have 256 unless told otherwise.
- **Which rows are given may differ** from DataFusion's among those that tie at a `LIMIT`. An `AVG`
  of large `BIGINT`s may differ in its last digits: WCOL adds them up exactly, and DataFusion as
  doubles.
- **Memory is the session's pool's:** half of what it has left at most, taken when the query starts,
  and the rest stays for other queries and for DataFusion's part of this one. So of a few queries at
  once each has half as much as the one before. WCOL plans a query again for less than half of the
  pool, and refuses it for less than 64 MiB. A pool under 128 MiB is DataFusion's alone. A small
  pool costs time: with 64 MiB for WCOL, it refuses 16 of the 27 queries above as they run or are
  planned (Q5, Q12, Q14, Q16 to Q18, Q20, Q21, Q23, Q27, Q28, Q33, Q34, Q36, Q38 and Q39), and with
  128 MiB seven (Q21, Q23, Q27, Q28, Q33, Q34 and Q39), which DataFusion then does. Without a limit
  on the pool, it is up to half of the machine's.
- **It writes to temporary files** past that, in the system's folder for them (`TMPDIR`). The
  folders and the limit of the session's disk manager are not WCOL's, so set `TMPDIR` too if you
  chose a larger disk. In a session that allows no temporary files, WCOL does nothing.
- **Its threads are its own,** as many as `target_partitions`, beside DataFusion's.
- **A file may be replaced between queries.** WCOL keeps the metadata of files it has read, up to
  50 MiB, and reads it again once a file is another.

### How fast it is

`rust/wcol-datafusion/bench` times each ClickBench query in DataFusion alone, without and with its
filters pushed down, and accelerated. Each has 4 threads, and the same allocator. DuckDB's CLI
makes the file, of 10 million rows, which it downloads:

```text
cd rust/wcol-datafusion/bench
duckdb < hits.sql
RUSTFLAGS="-C target-cpu=native" cargo run --release -- hits=hits_10m.parquet ../../../clickbench/wcol/queries.sql
```

- **A time is the median** of 5 runs, planning included, that the three take in turns, and of 50 for
  a query under 20 ms. A number after the files is another count than 5, and a list such as
  `0,10,11` after that is of some queries.
- **For 30 million rows** run `duckdb < hits_30m.sql` after that, which adds to the first file.
- **WCOL has half of the machine's memory** at most, and DataFusion no limit.
- **Each keeps the file's metadata** from one query to the next: WCOL in the
  accelerator, DataFusion in its cache.
- **"Times faster" is against the better of DataFusion's two,** query by query. Below 1, DataFusion
  alone is faster. The accelerated session is one without filters pushed down. Accelerating one with
  them pushed down works as well: WCOL takes the same queries, and what it leaves runs as in that
  session.
- **CPU time is beside it,** as a query may be faster only for keeping more threads busy.
- **Planning is timed by itself too,** until there is a plan to run.
- **It fails if two answers have different numbers of rows,** and lists the queries whose rows are
  not all the same, those where only WCOL's differ by themselves. These may be ties or the last
  digits of an average, which it does not check.
- **It lists the queries that WCOL leaves whole,** with the reason, and they count in the means.
- **For TPC-H at scale 1** run `duckdb < tpch.sql`, and give all eight tables, as
  `lineitem=lineitem.parquet,orders=orders.parquet` and so on, and `tpch_queries.sql`. WCOL leaves
  all 22 queries to DataFusion: 18 read a join, and Q1, Q6, Q15 and Q20 compute with decimals.

## A WCOL query as a table

```rust,no_run
use std::sync::Arc;

use datafusion::error::Result;
use datafusion::prelude::{DataFrame, SessionContext};
use wcol_datafusion::wcol::query::{Limits, Tables};
use wcol_datafusion::wcol::Threads;
use wcol_datafusion::WcolTable;

/// The URLs of one region, of `tables`' table `hits`.
async fn of_a_region(context: &SessionContext, tables: Arc<Tables>) -> Result<DataFrame> {
    let limits = Limits::new(8, 4 << 30);
    let by_url = "SELECT URL, RegionID, COUNT(*) AS c FROM hits GROUP BY URL, RegionID";
    let table = WcolTable::new(tables, by_url, limits, Threads::new(8))?;

    context.register_table("by_url", Arc::new(table))?;
    let sql = r#"SELECT * FROM by_url WHERE "RegionID" = 229 ORDER BY c DESC LIMIT 10"#;
    context.sql(sql).await
}
```

[Arrow in and out](arrow.md) says how to open `Tables`. `SELECT * FROM hits` makes a table of the
file itself. DataFusion lowers the case of names it is given without quotes, and WCOL's columns keep
theirs. Two columns may not have the same name.

- **WCOL does what the SQL you gave it says.** The rest of a query is DataFusion's: over `SELECT *
  FROM hits`, a `GROUP BY` runs in DataFusion. For DataFusion's SQL over a Parquet file, use
  [`accelerated`](#datafusions-own-tables-made-faster).
- **A scan asks for no more than it needs.** The columns, a `LIMIT` and most filters go to WCOL, as
  SQL around yours. These filters do: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN` and `IN` between a
  column of `INTEGER`, `BIGINT`, text or `DATE` and constants, `LIKE` with no backslash in it,
  `IS NULL`, and `AND`, `OR` and `NOT` of them. DataFusion applies the others, such as those on
  floats, decimals and timestamps, to what WCOL gives.
- **Large filters stay with DataFusion:** past 4 KiB of SQL for a scan's filters together, such as
  an `IN` of many values, or nested more than 16 deep.
- **A sum of integers past `BIGINT`** is read by a scan of the whole table alone, without a filter
  or a `LIMIT`. Any other fails there. `CAST(SUM(x) AS DOUBLE)` in your SQL has no such limit.
- **A part of an answer may cost more than all of it.** WCOL runs a grouped or sorted query whole
  before it filters its rows or leaves columns out. So put a filter in your SQL where you can.
- **Each scan runs the query again.** A table that is read twice in a query is worked out twice.
- **Rows come in no order,** even from SQL with an `ORDER BY`, as far as DataFusion knows. Give its
  query one if you need it.
- **WCOL runs on threads of its own,** as many as you say, and its `memory` is not taken from
  DataFusion's memory pool. Leave room for both.
- **To cancel,** drop the stream. The query then stops, within moments but not before the drop
  returns.
- **`WcolTable::new` may block** while it plans the query, and runs a subquery that has to come
  first. In async code, call it by `tokio::task::spawn_blocking`.

## What DataFusion gives as a table of WCOL's

```rust,no_run
use std::error::Error;

use datafusion::prelude::SessionContext;
use wcol_datafusion::arrow_table;
use wcol_datafusion::wcol::query::Tables;

/// `tables`, and DataFusion's table `orders`.
async fn with_orders(context: &SessionContext, tables: Tables) -> Result<Tables, Box<dyn Error>> {
    let orders = context.table("orders").await?.execute_stream().await?;
    Ok(tables.with_arrow("orders", arrow_table(orders).await?)?)
}
```

The whole of it is held in memory, and every row is looked at once as the table is made, on the
thread that awaits it. [Arrow in and out](arrow.md) says which types a query can read.
