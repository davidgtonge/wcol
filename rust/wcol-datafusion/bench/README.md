# wcol-datafusion-bench

Times each query of a file in DataFusion alone, and in a session that
[`wcol-datafusion`](../README.md) accelerates. It checks that both give the same number of rows, and
lists the queries that WCOL leaves to DataFusion. It is a package and a workspace of its own, so
that the tests of `wcol-datafusion` need not build it. It is not published.

`hits.sql` and `tpch.sql` make the data with DuckDB's command line. `hits.sql` downloads 10 million
rows of ClickBench's table. From this folder:

```sh
duckdb < hits.sql
RUSTFLAGS="-C target-cpu=native" cargo run --release -- hits=hits_10m.parquet ../../../clickbench/wcol/queries.sql
```

The arguments are:

1. the tables, as `name=file.parquet`, separated by commas
2. a file of queries, one on each line
3. how many times to run each, 5 if not given
4. which queries, such as `0,10,11`, by their lines counted from 0; all if not given

It prints a Markdown table. [docs/datafusion.md](../../../docs/datafusion.md#how-fast-it-is) says
how to read it, and how to run TPC-H.

It is built on `wcol` and `wcol-datafusion`, and needs Rust 1.95, which `rust-toolchain.toml` in the
folder above names. All of it is in `src/main.rs`. It has no tests.
