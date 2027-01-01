# An ADBC driver that runs in its caller's process

> **Open** (a prototype in main, in no release) · [PR #815](https://github.com/davidgtonge/wcol/pull/815) · [PR #905](https://github.com/davidgtonge/wcol/pull/905) · [adbc.md](../../adbc.md)

## Hypothesis

[ADBC](https://arrow.apache.org/adbc/) gives programs one interface to many databases, with Arrow for the answers. WCOL gives its answers as Arrow already, so a driver should need little code, and would let any program that speaks ADBC run WCOL without a binding of our own or a server.

## What was tried & results

- **Little code of its own, and no `unsafe`.** `adbc_ffi` makes the C functions, `wcol-arrow` the answers. The release library is 6 to 7 MB.
- **A database is a folder.** A Parquet file in it is a table, and a schema is a folder that the driver made and marked. The driver changes only what is in folders with its mark. Files that someone else put in the database's own folder are read, and never replaced or dropped.
- **A table gets its name once its file is whole,** in one step, so a query that is reading the old one reads it to its end.
- **Answers are streamed.** With 1.3 GB read, the process grew by 181 MB. Letting go of the reader stops the query.
- **The faults were at the edges ([PR #905](https://github.com/davidgtonge/wcol/pull/905)).** Eight were fixed a day later. A link to a disk that was not mounted left a file out of a table and said nothing. A comment of 70,000 letters, or a pattern of a million `%`, ended the whole process, which in a driver is the caller's process too.

## Decision

Open. It is in main so that it is built and tested with the rest. It has no views, inserts, transactions, parameters or files in S3, and its options and layout may change. It has been loaded on Linux and macOS, not on Windows.
