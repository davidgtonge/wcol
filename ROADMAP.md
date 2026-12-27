# Roadmap

Six goals, roughly in this order. There are no dates. WCOL stays small and fast as it grows: a feature that needs a second engine beside the first one does not go in.

## 1. Answer every query of ClickBench's randomized benchmark

ClickBench has a language model write new queries over its data, so that no engine can be tuned for them.

- **Today:** all 300 queries of the three published groups run. On 50 million rows with 32 GiB of memory, 299 match ClickHouse's answer. The last matches DuckDB's: the two round an exact half differently.
- **Next:** the same queries on a billion rows.
- **Done when:** every published group of queries is answered, on a billion rows too.

## 2. Join several tables

- **Today:** a query reads several tables, each of one or more files. The native host and Cloudflare join them, spilling to disk or to R2 when memory is short: `INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI` and `ANTI`, several in a query, inner ones in the order it estimates is best. The browser runs the same joins of one file with itself. The native host runs the 22 queries of TPC-H.
- **Next:** run TPC-H on Cloudflare, and read several files in the browser.
- **Done when:** the 22 queries of TPC-H give the right answers on all three.

## 3. Test on more data

- **Today:** answers are checked against DuckDB's on ClickBench's 43 queries, on the Parquet files of DuckDB's own tests, and on a set of small feature tests.
- **Next:** TPC-H and TPC-DS for joins, a public SQL test suite such as sqllogictest for the language itself, and real tables that look nothing like web analytics.
- **Done when:** each runs in CI, with its answers checked against another engine.

## 4. Read CSV files

- **Today:** the native command reads a CSV file as a table, and turns it into Parquet in little memory ([docs/csv.md](docs/csv.md)).
- **Next:** what it still refuses, such as compressed files, and several CSV files as one table.
- **Done when:** those give the same answers as DuckDB.

## 5. Read Iceberg tables directly

- **Today:** on Cloudflare, with a build option, a job can name a table in a REST catalog whose files are in R2. It reads the current snapshot, with renamed and added columns and without deleted rows, and skips files by their partitions and column statistics. A job can append its result to an unpartitioned table.
- **On the native host:** [`wcol-server`](docs/server.md) answers queries over such tables in S3, and over local files, by HTTP, and keeps their metadata in memory and blocks of their files on local disk. It is new: it has read ClickBench's 100M rows from R2 and its catalog, with DuckDB's answers, from one server near the data.
- **Next:** the same for the `wcol` command, a chosen snapshot, equality deletes and widened columns, and appends to partitioned tables.
- **Done when:** a query can name an Iceberg table in object storage or a REST catalog, and gives the same answer as another engine, deleted rows included.

## 6. Run dbt models

- **Today:** a first [dbt adapter](dbt/README.md). It builds `table` models, joins too, from declared Parquet and CSV files and from other models, keeps them as Parquet, and runs dbt's four generic tests. WCOL runs inside dbt, over a folder of your machine, or on Cloudflare, where Iceberg tables can be sources too. Both have built only small projects.
- **Next:** the adapter and the Python package on PyPI, then seeds, `view` and `incremental` models. On Cloudflare, tables that WCOL itself keeps and names, so that the adapter needs no keys to the bucket. Writing Iceberg tables comes after.
- **Done when:** `dbt build --target wcol --select ...` builds part of a real project, and its tables match the warehouse's.
