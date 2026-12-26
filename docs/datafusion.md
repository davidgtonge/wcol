# WCOL beside DataFusion

The crate `wcol-datafusion` lets a program that uses
[DataFusion](https://datafusion.apache.org) ask WCOL for the parts it wants WCOL to do. A WCOL query
is a table there, and what DataFusion gives can be a table of WCOL's. Batches go between them as
Arrow, without a copy.

It is for DataFusion 56, which needs Rust 1.95. Like `wcol`, it is not on crates.io, and is new: its
names may still change.

```toml
[dependencies]
wcol = { git = "https://github.com/davidgtonge/wcol", rev = "...", default-features = false, features = ["zstd"] }
wcol-datafusion = { git = "https://github.com/davidgtonge/wcol", rev = "..." }
```

To a program that has DataFusion already it adds WCOL's own crates and three small ones.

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
  FROM hits`, a `GROUP BY` runs in DataFusion. Put the heavy part in WCOL's SQL.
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
