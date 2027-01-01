# wcol-predicate

The filters of [WCOL](https://wcol.dev), a SQL query engine: what a `WHERE` condition is, and the
code that tests it on a batch of rows. The planner writes the conditions, and both the Parquet
scanner and the scan task test them. This crate is below all three, so that a condition means the
same in each.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), or
[`wcol-datafusion`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol-datafusion) beside
DataFusion.

## Where to start

- **`Predicate`** (`src/spec.rs`) is a condition as the planner writes it, such as a comparison of a
  column with a `Literal`.
- **`compile`** turns predicates into `Filter`s for the types that the columns have.
- **`Conjunction`** holds filters that must all pass. Its `retain` takes a batch and a mask of
  selected rows, and clears the bits of the rows that fail.
- **`integer`, `float` and `text`** have the loops over values. They write packed bits.
  [AGENTS.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-predicate/AGENTS.md) has the
  rules for them.

It is built on `wcol-data`. `wcol-parquet`, `wcol-exec` and `wcol-plan` use it.

## Tests

From `rust/`:

```sh
cargo test -p wcol-predicate
```

`tests/oracle.rs` checks every kind of predicate against a plain second implementation.
