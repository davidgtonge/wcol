# wcol-nodejs

The native half of the `@wcol/node` npm package. Node.js loads it as an add-on. It is a crate of its
own because it builds a library for Node.js alone. To query files from Node.js, use the package:
[nodejs/README.md](../../nodejs/README.md) says how. This crate is internal to WCOL and is not
published.

The JavaScript in `nodejs/` is the only code that loads it. It passes tables and queries as JSON,
and gets an answer's columns back in batches.

## Where to start

- **`src/lib.rs`** lists the functions that the add-on exports, such as `connect` and `start`.
- **`src/run.rs`** runs a query on a thread of its own.
- **`src/values.rs`** lays out an answer's columns as JavaScript reads them.
- **`src/gate.rs`** stops a query from running too far ahead of its reader.
- **`src/napi.rs`** calls Node.js, and has all of the crate's `unsafe`.

It is built on [`wcol`](../wcol), and on `wcol-host`, `wcol-plan`, `wcol-exec` and `wcol-data` below
it. No other crate uses it.

## Tests

The crate's own, from `rust/`:

```sh
cargo test -p wcol-nodejs
```

Those of the whole package, from the root of the repository. This makes a release build first:

```sh
npm run test:nodejs
```
