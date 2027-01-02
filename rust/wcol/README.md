# WCOL

[WCOL](https://wcol.dev) is a SQL query engine that runs inside your program, over Parquet files,
CSV files and [Arrow](https://arrow.apache.org) tables in memory. It keeps to the memory it is
given, and writes to temporary files past that.

The library is called `wcol`, whatever this package is called: on crates.io, `wcol` is another
project's.

```toml
[dependencies]
wcol-engine = { version = "0.4", default-features = false, features = ["zstd"] }
```

```rust,no_run
use std::error::Error;
use std::sync::{atomic::AtomicBool, Arc};

use wcol::query::{Limits, Query, Table, Tables};
use wcol::Threads;

fn main() -> Result<(), Box<dyn Error>> {
    let table = Table::new("hits", vec!["hits.parquet".into()]);
    let tables = Arc::new(Tables::open(vec![table])?);
    let by_url = "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL";
    let query = Query::new(tables, by_url, Limits::new(8, 4 << 30));
    let stop = Arc::new(AtomicBool::new(false));
    // Arrow's C stream, which every version of every Arrow library reads.
    let _answer = query.arrow_stream(Threads::new(8), stop)?;
    Ok(())
}
```

- **To embed it,** leave its default features off, as above: they are for the `wcol` command. Then
  turn on what you read: `zstd` and `gzip` for Parquet's pages, `csv` for CSV files,
  `vortex` for Vortex files. `remote` reads files in S3 and at URLs. Leave `alloc-track-native`, `delta`, `iceberg`, `kmeans` and
  `test-support` off: they are for WCOL's own programs and tests.
- **For `RecordBatch`es** of the `arrow` crates, add
  [`wcol-arrow`](https://crates.io/crates/wcol-arrow).
- **In a program that uses DataFusion,** take
  [`wcol-datafusion`](https://crates.io/crates/wcol-datafusion) instead.

**For the `wcol` command, take [a download](https://wcol.dev/docs/install/).** `cargo install wcol-engine`
builds it too, but without the LTO that the downloads have, nor their AVX2 on x86-64.

[The guide](https://github.com/davidgtonge/wcol/blob/main/docs/arrow.md) says how answers stream, how
to cancel a query, and which build settings matter. WCOL is new, and its names may still change in a
minor version.

The crates it is built on, `wcol-exec` and the like, are internal and promise nothing.
