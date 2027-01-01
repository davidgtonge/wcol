# wcol-adbc

**An unreleased prototype.** Its options and its layout on disk may change.

WCOL as an [ADBC](https://arrow.apache.org/adbc/) driver: a shared library that an ADBC client loads
to run SQL over a folder of Parquet files. WCOL runs in the client's own process, and there is no
server. It is a crate of its own because it is a library for other programs to load, and only it
needs ADBC's crates.

Build it from `rust/`:

```sh
cargo build --release -p wcol-adbc
```

That makes `target/release/libadbc_driver_wcol.so`, or `.dylib` on a Mac. A client is given its
path, and the option `uri`, which is the folder. Each Parquet file there is a table.
[docs/adbc.md](../../docs/adbc.md) has an example in Python, the statements that run, and what the
driver may change on disk.

## Where to start

- **`src/driver.rs`** has ADBC's objects. The crate `adbc_ffi` makes C functions of them.
- **`src/session.rs`** runs a connection's statements.
- **`src/folder.rs`** finds the tables in a folder, and only reads.
- **`src/schema.rs`** is the one place that writes: schemas that the driver itself made.

It is built on [`wcol`](../wcol), [`wcol-arrow`](../wcol-arrow), `wcol-plan` and `wcol-data`. No
other crate uses it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-adbc
```

Two more load the built library as a client does: `tests/library.rs`, which is ignored unless asked
for, and `tests/client.py`. The workflow `adbc.yml` runs both.
