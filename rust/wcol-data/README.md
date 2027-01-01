# wcol-data

The data that the crates of [WCOL](https://wcol.dev), a SQL query engine, hand to each other. It is
a crate of its own so that the scanner, the reducer, the planner and the hosts all mean the same
thing by a batch, a column and an error. It depends on no other crate.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`batch`**: `WcolBatch` and `WcolColumn` borrow rows where they lie. `OwnedWcolBatch` and
  `OwnedColumn` hold rows of their own.
- **`catalog`**: what a column is: its physical type, and what its values mean, such as a date.
- **`mask`**: the packed bits that say which rows of a batch a filter kept.
- **`wcs` and `wcs_frame`**: the frames that batches travel in between tasks. `RowBatchWcsEgress`
  writes them and `RowBatchWcsIngress` reads them.
- **`error`**: `WcolError`, and the `ErrorClass` that says whether another try may help.
- **`stop`**: `Until`, which says how long a piece of work is wanted.

Nearly every other WCOL crate uses it.
[The crate map](https://github.com/davidgtonge/wcol/blob/main/docs/crate-layout.md) says which.

## Tests

From `rust/`:

```sh
cargo test -p wcol-data
```
