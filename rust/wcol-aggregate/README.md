# wcol-aggregate

`GROUP BY` in [WCOL](https://wcol.dev), a SQL query engine: the table of groups, the aggregates such
as `COUNT` and `SUM`, and what happens when the groups do not fit in memory. It does no I/O and
starts no thread, so that every host runs the same code. That is why it is a crate of its own.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`Reducer`** merges partial aggregates from many streams into one. Its caller calls `step` with
  an `Event`, and does the `Action` that comes back, such as writing groups to disk or sending a
  frame.
- **`Config`** sets a reducer's sizes. `Reducer::bytes_for` says the memory they come to.
- **`combine`** is the smaller table that a scan uses, to send fewer rows to the reducer.
- **`agg` and `sketch`** have the aggregates, and the sketches that `APPROX_COUNT_DISTINCT` keeps.

[AGENTS.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/AGENTS.md) has the
rules for a change, and
[docs/partitioned-spill.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/partitioned-spill.md)
says how groups are written to disk and read back.

It is built on `wcol-data`, of which it uses only the frame format. `wcol-exec` and `wcol-plan` use
it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-aggregate
```

`tests/sim` runs the reducer on a made-up host that cuts, mixes and fails its input.
