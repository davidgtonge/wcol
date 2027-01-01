# WCOL's answers as Arrow record batches

[WCOL](https://wcol.dev) is a SQL query engine that runs inside your program. This crate takes
`RecordBatch`es of the [`arrow`](https://crates.io/crates/arrow) crates, version 60, as its tables,
and gives its answers as them, without a copy.

```toml
[dependencies]
wcol-arrow = "0.3"
```

- **`record_batches`** runs a query, and gives its answer as a `RecordBatchReader`.
- **`answer_schema`** gives the columns of the answer without running it.
- **`table`** makes a table of batches that you have.

[The guide](https://github.com/davidgtonge/wcol/blob/main/docs/arrow.md) has an example of each. The
engine is a package apart, whose library is called `wcol`. In a program that uses DataFusion, take
[`wcol-datafusion`](https://crates.io/crates/wcol-datafusion) instead.
