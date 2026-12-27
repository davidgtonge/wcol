# WCOL beside DataFusion

The crate `wcol-datafusion` lets a program that uses
[DataFusion](https://datafusion.apache.org) have WCOL do parts of its queries. DataFusion's own
tables of Parquet files can be [made faster](#datafusions-own-tables-made-faster), a WCOL query can be
a table there, and what DataFusion gives can be a table of WCOL's. Batches go between them as Arrow,
without a copy.

It is for DataFusion 56, which needs Rust 1.95. Like `wcol`, it is not on crates.io, and is new: its
names may still change.

```toml
[dependencies]
wcol = { git = "https://github.com/davidgtonge/wcol", rev = "...", default-features = false, features = ["zstd"] }
wcol-datafusion = { git = "https://github.com/davidgtonge/wcol", rev = "..." }
```

To a program that has DataFusion already it adds WCOL's own crates and three small ones.

## DataFusion's own tables, made faster

`accelerated` gives a session whose queries over Parquet files are DataFusion's as before, but for
the parts that WCOL is faster at, which WCOL does. The tables are DataFusion's, and so are the types,
names and values of an answer:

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
ClickBench has these, over 10 million rows, with 4 threads on an AMD Ryzen 5 3600, and "times
faster" is against the better of DataFusion with its filters pushed down and without:

| Kind | WCOL does it | ClickBench's | Times faster |
| --- | --- | --- | --- |
| The first groups, with `COUNT`, `MIN`, `MAX` or no aggregate | yes | 16 queries | 1.0 to 8.8 |
| The first rows by an order, with a filter | yes | Q23 to Q26 | 1.3 to 2.4 |
| The first rows by an order of a whole table | no | none | not measured |
| The first groups with `SUM`, `AVG`, `COUNT(DISTINCT)`, or `MIN` or `MAX` of text | no | Q9, Q21, Q22, Q27, Q28, Q30 to Q32 | |
| `COUNT(DISTINCT)` alone | no | Q4, Q5, Q8, Q10, Q11, Q13 | |
| Groups by one key of 16 bits or fewer | no | Q7 | |
| Groups without a `LIMIT` | no | none | not measured |
| One group of all rows | no | Q0 to Q3, Q6, Q20, Q29 | |

- **Q41 is level.** It and the other short queries, Q36 to Q42, take up to twice the CPU time of
  DataFusion, which reads their few row groups on fewer threads.
- **Planning takes about a millisecond more** for a short query, and up to four for one that reads
  every row group of a large file: WCOL plans its part, and DataFusion the same one to stand by.
- **What WCOL may answer otherwise stays with DataFusion,** as [below](#ordinary-sql-over-a-wcol-table),
  and so does a table with partition columns, encrypted files, files not on this machine's disk, or
  files whose columns differ from each other's. So does a column whose name has capitals where the
  file's does not, or the other way round. So do columns of unsigned integers, decimals, lists, bytes, and
  timestamps but those of microseconds without a time zone.
- **Files compressed as WCOL was not built to read stay too.** It reads Snappy always, ZSTD with
  `wcol`'s feature `zstd`, and gzip with `gzip`. DataFusion reads both, so without the features these
  files are just no faster.
- **It is decided as a query is planned.** `EXPLAIN` shows WCOL's part as `WcolExec`, with its SQL,
  and `EXPLAIN VERBOSE` says why there is none.
- **What WCOL refuses as it runs, DataFusion does.** No plan can tell how long a text is, or how much
  memory is left. WCOL refuses a query if the keys of a group are together longer than 64 KiB, if a row
  of the first rows by an order is, with what it is ordered by, or if it needs more memory than it is
  given. Then DataFusion's own plan of the part runs, from the start, and `EXPLAIN ANALYZE` says so
  with WCOL's reason, as `wcol_refused`. The query takes the time of both, so leave a `GROUP BY` of
  whole documents to a session without WCOL. Any other error of WCOL's is the query's, and so is any
  after its first rows.
- **A table of more than 100 files stays too.** WCOL has each file open for as long as it reads the
  table, and up to 100 between queries, out of those that your program may have open. macOS lets a
  program have 256 unless told otherwise.
- **Which rows are given may differ** from DataFusion's among those that tie at a `LIMIT`.
- **Memory is the session's pool's:** half of it at most, taken when the query starts. If the pool has
  less left, WCOL asks for half as much until it is given it, and plans the query again for that. With
  less than 64 MiB left it refuses the query, and a pool under 128 MiB is DataFusion's alone. Without a limit on the
  pool, it is up to half of the machine's.
- **It writes to temporary files** past that, in the system's folder for them (`TMPDIR`). The folders
  and the limit of the session's disk manager are not WCOL's, so set `TMPDIR` too if you chose a
  larger disk. In a session that allows no temporary files, WCOL does nothing.
- **Its threads are its own,** as many as `target_partitions`, beside DataFusion's.
- **A file may be replaced between queries.** WCOL keeps the metadata of files it has read, up to
  50 MiB, and reads it again once a file is another.

## A WCOL query as a table

```rust,no_run
use std::sync::Arc;

use datafusion::error::Result;
use datafusion::prelude::{DataFrame, SessionContext};
use wcol::query::{Limits, Tables};
use wcol::Threads;
use wcol_datafusion::WcolTable;

/// The URLs of one region, of `tables`' table `hits`.
async fn of_a_region(context: &SessionContext, tables: Arc<Tables>) -> Result<DataFrame> {
    let limits = Limits { scans: 8, memory: 4 << 30 };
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
  FROM hits`, a `GROUP BY` runs in DataFusion, unless you add [the rule below](#ordinary-sql-over-a-wcol-table).
- **A scan asks for no more than it needs.** The columns, a `LIMIT` and most filters go to WCOL, as
  SQL around yours. These filters do: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN` and `IN` between a
  column of `INTEGER`, `BIGINT`, text or `DATE` and constants, `LIKE` with no backslash in it,
  `IS NULL`, and `AND`, `OR` and `NOT` of them. DataFusion applies the others, such as those on
  floats, decimals and timestamps, to what WCOL gives.
- **Large filters stay with DataFusion:** past 4 KiB of SQL for a scan's filters together, such as
  an `IN` of many values, or nested more than 16 deep.
- **A sum of integers past `BIGINT`** is read by a scan of the whole table alone, without a filter or
  a `LIMIT`. Any other fails there. `CAST(SUM(x) AS DOUBLE)` in your SQL has no such limit.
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

## Ordinary SQL over a WCOL table

With `optimizer_rules`, DataFusion hands WCOL a whole grouping, or the first rows by an order, of a
query over one `WcolTable`. So the table can be `SELECT * FROM hits`, and the query plain DataFusion
SQL:

```rust,no_run
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

fn context() -> SessionContext {
    let rules = wcol_datafusion::optimizer_rules();
    let state = SessionStateBuilder::new().with_default_features().with_optimizer_rules(rules);
    SessionContext::new_with_state(state.build())
}
```

These are DataFusion's own rules and one more. If you have rules of your own, add them to this list.

WCOL is asked only where its answer is DataFusion's:

- **What goes to WCOL:** `GROUP BY`, `HAVING`, and `ORDER BY` with a `LIMIT`, with `COUNT`,
  `COUNT(DISTINCT)`, `MIN`, `MAX`, and `SUM` and `AVG` of `INTEGER` and `BIGINT`. Keys and arguments
  may be columns, constants, `length`, `date_trunc` and `extract` from a year to a minute, `CASE`, small
  integers added or taken away, and `regexp_replace` with a constant pattern and no flags.
- **What stays with DataFusion:** joins, windows, `ROLLUP`, other functions, `MIN` and `MAX` of text, and keys, `MIN`, `MAX`
  and orders of floats. So does a grouping whose filter is one that a scan does not take. Patterns
  with `\w`, `\d`, `\s` or `\b` stay too: they match all of Unicode there, and ASCII in WCOL.
- **A table of SQL that is itself grouped, or has a subquery,** is as without the rule. WCOL would
  have to run it to plan a query over it.
- **Text past 64 KiB** may be an error, as a group's key or in the first rows by an order, where
  DataFusion answers.
- **An `AVG` of large `BIGINT`s may differ in its last digits.** WCOL adds them up exactly, and
  DataFusion as doubles.
- **Between rows that tie at a `LIMIT`,** either may be given, as with DataFusion alone.
- **A `SUM` past `BIGINT` that is read is an error,** where DataFusion's wraps around. In a `HAVING`
  or an `ORDER BY` alone it is the exact sum.
- **`EXPLAIN` shows it.** What WCOL was asked for is one `TableScan` there, with no `Aggregate` or
  `Sort` of its own beneath it.

### How fast it is

`rust/wcol-datafusion/bench` times each ClickBench query in DataFusion alone, without and with its
filters pushed down, and over a WCOL table. Each has 4 threads, and the same allocator. DuckDB's CLI
makes the file, of 10 million rows, which it downloads:

```text
cd rust/wcol-datafusion/bench
duckdb < hits.sql
RUSTFLAGS="-C target-cpu=native" cargo run --release -- hits_10m.parquet ../../../clickbench/wcol/queries.sql
```

- **A time is the median** of 5 runs, planning included, that the three take in turns, and of 50 for
  a query under 20 ms. A number after the files is another count than 5, and a list such as
  `0,10,11` after that is of some queries.
- **WCOL has 8 GiB of memory** at most, and DataFusion no limit.
- **Each keeps the file's metadata** from one query to the next: WCOL in its `Tables`, DataFusion in
  its cache.
- **"Times faster" is against the better of DataFusion's two,** query by query. Below 1, DataFusion
  alone is faster.
- **CPU time is beside it,** as a query may be faster only for keeping more threads busy.
- **It checks the number of rows of each answer,** not the rows: the tests of the crate do that.

## What DataFusion gives as a table of WCOL's

```rust,no_run
use std::error::Error;

use datafusion::prelude::SessionContext;
use wcol::query::Tables;
use wcol_datafusion::arrow_table;

/// `tables`, and DataFusion's table `orders`.
async fn with_orders(context: &SessionContext, tables: Tables) -> Result<Tables, Box<dyn Error>> {
    let orders = context.table("orders").await?.execute_stream().await?;
    Ok(tables.with_arrow("orders", arrow_table(orders).await?)?)
}
```

The whole of it is held in memory, and every row is looked at once as the table is made, on the
thread that awaits it. [Arrow in and out](arrow.md) says which types a query can read.
