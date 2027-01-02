# wcol-cache

Keeps what was read of files elsewhere, so that the next query need not fetch it again. It is a
crate of its own because it knows nothing of S3, Parquet or queries, and can be tested without them.
It is internal to WCOL, is not published, and promises no stable interface.

## Where to start

- **`Blocks`** keeps blocks of files on local disk, 256 KiB each. Its user names a `File`, gives a
  way to fetch a range of its bytes, and gives a `Disk` to keep them on. A block that several
  readers want at once is fetched once. When the disk is full, `src/s3fifo.rs` says which block
  goes.
- **`Kept`** keeps small values in memory by name, such as a table's metadata. Past its limit the
  oldest go first.

A name must stand for the same bytes for ever, as nothing here goes stale. The name of a file that
may change has to say which version it is.

It starts empty in each process: nothing reads what an earlier one left on the disk.

It is built on `wcol-data`, for its errors and for when to stop. [`wcol-lake`](../wcol-lake),
[`wcol-tables`](../wcol-tables) and [`wcol-server`](../wcol-server) use it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-cache
```
