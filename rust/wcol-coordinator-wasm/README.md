# wcol-coordinator-wasm

The Wasm module that plans a query and finishes its result. Cloudflare's coordinator Durable Object
and the browser load it. It has no code of its own: it chooses which exports of
[`wcol-exec`](../wcol-exec) and [`wcol-plan`](../wcol-plan) to keep. It is a crate of its own so
that the other module, [`wcol-node-wasm`](../wcol-node-wasm), can leave the planner out. It is
internal to WCOL and is not published.

It can run every kind of task too, so a small job needs no other module.

Those two are the only WCOL crates that it is built on, and no crate uses it. The Worker in
`cloudflare/src/coordinator/` loads the module, and so does `src/browser/worker.ts`.

## Build

From the root of the repository:

```sh
npm run build:coordinator-wasm
```

This needs the target `wasm32-unknown-unknown`, Binaryen, and a clang that compiles to Wasm, as ZSTD
is C. [CONTRIBUTING.md](../../CONTRIBUTING.md#what-you-need) says how to install them.

Iceberg tables are left out by default. This adds them:

```sh
node scripts/build-split-wasm.mjs coordinator iceberg
```

## Tests

It has none of its own. `npm test` runs the TypeScript tests, many of which run the built module.
They are skipped if it is not built.
