# wcol-iceberg

Reads and writes the metadata of [Iceberg](https://iceberg.apache.org) tables for
[WCOL](https://wcol.dev), a SQL query engine. It takes the bytes of metadata files and says which
data files a table has now. It fetches nothing. It is a crate of its own so that a build without
Iceberg leaves it out.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

A table's metadata is a chain of files, each naming the next:

1. **`Table::parse`** reads the metadata JSON: the table's columns and its current snapshot.
2. **`manifests`** reads that snapshot's manifest list.
3. **`TableFiles::read`** reads each manifest: the data files, and those that say which rows are
   deleted.

**`append`** makes what a commit to the table's catalog needs to add files to it. **`Room`** bounds
the memory that reading takes.

What the crate does not know, it refuses with `Error::Unsupported`. To pass over a file or a delete
would give a wrong answer.

It is built on no other WCOL crate. Only `wcol-plan` uses it, with its feature `iceberg`.

## Tests

From `rust/`:

```sh
cargo test -p wcol-iceberg
```
