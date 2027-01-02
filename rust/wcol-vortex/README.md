# wcol-vortex

Reads [Vortex](https://vortex.dev) files for [WCOL](https://wcol.dev), a SQL query engine, without
the Vortex library. It does no I/O: it says which bytes it needs, and its caller reads them.

**It is internal to WCOL and promises no stable interface:** any release may change or remove what
is in it. Programs use [`wcol`](https://github.com/davidgtonge/wcol/tree/main/rust/wcol), whose
feature `vortex` turns it on.

It reads what Vortex's default writer gives for a table of numbers, booleans, text, dates, times
and decimals, of the frozen edition `core2026.08.1`. Any other layout, array or type is refused by its ID.
[docs/vortex.md](https://github.com/davidgtonge/wcol/blob/main/docs/vortex.md) says what that means
for a query, and [the design
note](https://github.com/davidgtonge/wcol/blob/main/docs/diary/decisions/vortex-scanner.md) why it is
built as it is.

## Where to start

- **`open`** reads the end of a file into a `Footer`: its columns, and where their segments lie.
- **`Scanner`** decodes the footer's columns into batches, a range of rows at a time. Its caller
  calls `step` with an `Event`, and does the `Action` that comes back: read these bytes, take this
  batch. What it holds stays within `Config::memory_bytes`.

## Tests

From `rust/`:

```sh
cargo test -p wcol-vortex
```
