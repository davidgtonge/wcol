# wcol-delta

Reads the log of a [Delta Lake](https://delta.io) table for [WCOL](https://wcol.dev), a SQL query
engine. It takes the bytes of the log's files and says which columns and data files the table has,
and which of their rows are deleted. It fetches nothing. It is a crate of its own so that a build
without Delta Lake leaves it out.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol) with its
feature `delta`.

## Where to start

A table's log is a folder, `_delta_log`, of numbered commits:

1. **`commits`** takes the names in that folder and says which files make a version.
2. **`Table::read`** reads them: the table's columns, and what a reader has to know to read it.
3. **`Table::files`** gives the data files, each with its deleted rows or the file that lists them.

Writers leave a partition column out of the data files, as all of a file's rows have one value of it.
That value is a text in the log, and **`DataFile::partitioned`** has it as the column's type. A text
that is no value of the type is an error. Some do not say enough to know the value: a `timestamp`
without a zone is in the time zone of the machine that wrote it, which the log does not name. Then
`Constant::Untold` says so, and a query that reads the column is refused.

What the crate does not know, it refuses with `Error::Unsupported`. To pass over a file or a delete
would give a wrong answer. A table whose first commits are gone, as they are after a checkpoint and a
clean-up, is refused too.

What the two formats have alike is [`wcol-iceberg`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-iceberg)'s:
the column types, the bitmaps of deleted rows, and the bound on the memory that reading takes. Only
`wcol-plan` uses this crate, with its feature `delta`.

## Tests

From `rust/`:

```sh
cargo test -p wcol-delta
```
