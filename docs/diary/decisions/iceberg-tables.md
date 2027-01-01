# Iceberg tables without an Iceberg library

> **Adopted** (an optional part of the build) · [PR #261](https://github.com/davidgtonge/wcol/pull/261) · [PR #306](https://github.com/davidgtonge/wcol/pull/306) · [PR #513](https://github.com/davidgtonge/wcol/pull/513) · [PR #634](https://github.com/davidgtonge/wcol/pull/634) · [PR #654](https://github.com/davidgtonge/wcol/pull/654)

## Hypothesis

An Iceberg table is Parquet files and metadata that says which of them count now. If a small crate reads that metadata without I/O, each host can fetch it in its own way, and the scans need only two new things: to leave deleted rows out, and to fill a column that an older file lacks.

## What was tried & results

- **Metadata is read step by step.** The reader says which file it needs next, and the host fetches it. The same code runs in a Worker and in the query server.
- **Columns go by field id, not by name,** so a renamed or added column reads right from files written before.
- **Deleted rows:** the rows that position deletes and deletion vectors name are left out of every answer. A table with equality deletes is refused.
- **Skipping files.** The planner leaves out files that the `WHERE` rules out, by partition or by the columns' bounds, in joins and subqueries too. Over ClickBench's 100 million rows in 184 files on R2, one counter's rows read 0.3 MB and not 31.
- **Appending ([PR #306](https://github.com/davidgtonge/wcol/pull/306)).** The snapshot's id is chosen when the job is submitted, and each try looks for it first. So a commit whose reply was lost is not made twice. If another writer won, the commit is built again on the new head.
- **What is not known is refused.** To pass over a kind of file or delete that the reader does not know would give a wrong answer and say nothing. A review on 2026-12-27 found broken tables that were read as something else ([PR #634](https://github.com/davidgtonge/wcol/pull/634), [PR #654](https://github.com/davidgtonge/wcol/pull/654)).

**Size.** Reading Iceberg makes the Wasm larger, and most jobs never need it. So its planner is an option of the build. The part in the scans is in every build, so that the programs sent between Workers have one form.

## Decision

Adopted: `wcol-iceberg` reads and writes the metadata, `wcol-plan` plans with it under the feature `iceberg`, and each host fetches. Writing is appending alone, to tables without partitions or a sort order.
