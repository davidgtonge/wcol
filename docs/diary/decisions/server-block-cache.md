# What the query server keeps between queries

> **Adopted** · [PR #513](https://github.com/davidgtonge/wcol/pull/513) · [PR #550](https://github.com/davidgtonge/wcol/pull/550) · [PR #752](https://github.com/davidgtonge/wcol/pull/752) · [PR #903](https://github.com/davidgtonge/wcol/pull/903) · [PR #904](https://github.com/davidgtonge/wcol/pull/904)

## Hypothesis

The `wcol` command starts a process for each query, so each opens its files and reads their footers anew, and reads files in S3 from S3 every time. A process that stays up could keep what those have in common. What it keeps should never make an answer wrong or old, and should not depend on two people asking the same thing.

## What was tried & results

- **What is kept:** files open with their footers, the metadata of Iceberg tables in memory, and blocks of files in S3 and at URLs on local disk, 256 KiB each.
- **Answers are not kept.** A block serves every query that reads that part of a file, and it cannot go stale, as its name holds the file's version.
- **Which block goes when the disk is full:** S3-FIFO, as a scan of much that nobody asks for again should not push out what is asked for often. A query counts once a block, and not at every read as in the paper: one query reads a block many times, for the columns in it, and that says nothing of whether another will. The same policy was [tried for groups in memory](../experiments/aggregation-cache-lab.md) and dropped there.
- **Against the command,** medians over ClickBench's 100 million rows on a busy Mac's own disk: `MIN` and `MAX` of a date 9.6 → 1.6 ms, `COUNT(*)` 16.5 → 3.2 ms, the top URLs of one counter 81 → 66 ms. The gain is that of starting and opening, so long queries gain little. For a file of 500,000 rows at a URL 20 ms away, three queries took 70, 71 and 96 ms from the command, and 2.2, 7.8 and 28.7 ms once their blocks were kept.
- **A disk that fails** is not a query that fails. A block that could not be read back failed every query that needed it, until [PR #752](https://github.com/davidgtonge/wcol/pull/752) had it fetched again.
- **Small machines.** With 512 MiB the server started and then refused every query, as four at once had 12 MiB each. It now runs as many at once as its memory has room for ([PR #903](https://github.com/davidgtonge/wcol/pull/903)), and gives freed memory back before a query that may lack room ([PR #904](https://github.com/davidgtonge/wcol/pull/904)).
- **Fetching ahead** of what the scans ask for was measured and left as it was: see [that note](../experiments/fetching-ahead-of-scans.md).

## Decision

The server keeps bytes, and no answers. The cache is a crate that knows nothing of S3, Parquet or queries (`wcol-cache`). It starts empty: what an earlier process kept is not read again.
