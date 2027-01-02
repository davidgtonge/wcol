# wcol-lake

Says which files an Iceberg table of a catalog is made of now, and which of them a query may need.
It is a crate of its own because that is apart from running a query: it opens no data file, and
knows nothing of the host that does. It is internal to WCOL, is not published, and promises no
stable interface.

## Where to start

- **`Lake`** is the tables of one catalog. `metadata_location` asks the catalog where a table's
  metadata is now. `find` takes a `Snapshot` of a table and maybe a query, and gives a `Found`: the
  metadata that planning needs, and the data files that may hold rows of the query.
- **`catalog::Catalog`** is a catalog of the Iceberg REST protocol, or AWS Glue.

The metadata's format is not read here. [`wcol-plan`](../wcol-plan) reads it and names the next
files to read. This crate fetches them and keeps them in memory between queries.

It is built on `wcol-plan`, [`wcol-remote`](../wcol-remote), [`wcol-cache`](../wcol-cache) and
`wcol-data`. [`wcol-tables`](../wcol-tables) and [`wcol-server`](../wcol-server) use it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-lake
```

They run against a small catalog and S3 of their own, in `tests/warehouse/`.
