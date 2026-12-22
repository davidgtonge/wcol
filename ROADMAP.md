# Roadmap

Five goals, roughly in this order. There are no dates. WCOL stays small and fast as it grows: a feature that needs a second engine beside the first one does not go in.

## 1. Answer every query of ClickBench's randomized benchmark

ClickBench has a language model write new queries over its data, so that no engine can be tuned for them.

- **Today:** in a rehearsal on 22 December 2026, WCOL answered 153 of 300 such queries and refused 146 with a message. One counted as wrong, over how a tie is rounded. Nothing crashed.
- **Next:** what refuses the most. That is joins (35 queries), then subqueries that refer to the query around them (27), `UNION`, `INTERSECT` and `EXCEPT` (27).
- **Done when:** every published group of queries is answered, on a billion rows too.

## 2. Join several tables

Joins refuse the most random queries, so this starts as part of the first goal.

- **Today:** a query reads one table. A few joins of a table with itself work. A general hash join for the native host is written, but not merged ([#116](https://github.com/davidgtonge/wcol/pull/116), [#121](https://github.com/davidgtonge/wcol/pull/121)).
- **Next:** merge it, let it spill to disk when memory is short, and let a query name several files. Then the same join on Cloudflare and in the browser.
- **Done when:** the 22 queries of TPC-H give the right answers on all three.

## 3. Test on more data

- **Today:** answers are checked against DuckDB's on ClickBench's 43 queries, on the Parquet files of DuckDB's own tests, and on a set of small feature tests.
- **Next:** TPC-H and TPC-DS for joins, a public SQL test suite such as sqllogictest for the language itself, and real tables that look nothing like web analytics.
- **Done when:** each runs in CI, with its answers checked against another engine.

## 4. Read Iceberg tables directly

- **Today:** WCOL reads the Parquet files it is given.
- **Next:** find a table's files from its Iceberg metadata, for a chosen snapshot, and skip files by partition and column statistics. Then changed schemas and deleted rows. Reading comes first, writing later.
- **Done when:** a query can name an Iceberg table in object storage or a REST catalog, and gives the same answer as another engine, deleted rows included.

## 5. Run dbt models

- **Today:** nothing yet.
- **Next:** a dbt adapter, so that chosen models of an existing project run on WCOL and not on the warehouse. It needs joins, and a way to write results as Parquet or Iceberg tables. It starts with `table` models and dbt's own tests.
- **Done when:** `dbt build --target wcol --select ...` builds part of a real project, and its tables match the warehouse's.
