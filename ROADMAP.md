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

- **Today:** on Cloudflare, with a build option, a job can name a table in a REST catalog whose files are in R2. It reads the current snapshot, with renamed and added columns and without deleted rows, and skips files by their partitions and column statistics.
- **Next:** the same on your machine and from S3, a chosen snapshot, equality deletes and widened columns. Reading comes first, writing later.
- **Done when:** a query can name an Iceberg table in object storage or a REST catalog, and gives the same answer as another engine, deleted rows included.

## 6. Run dbt models

- **Today:** a first [dbt adapter](dbt/README.md), tried against a local WCOL only. It builds `table` models that read one table, from declared Parquet or Iceberg sources and from other models, writes them as Parquet, and runs dbt's four generic tests.
- **Next:** try it on a Cloudflare deployment. Then models that join, which needs WCOL to write a join's result as Parquet, and a job API that names an export's files, so that the adapter needs no keys to the bucket. Writing Iceberg tables comes after.
- **Done when:** `dbt build --target wcol --select ...` builds part of a real project, and its tables match the warehouse's.
