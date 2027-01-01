# wcol-node-wasm

The Wasm module that runs scan and reducer tasks on Cloudflare's node Durable Objects. It has no
code of its own: it chooses which exports of [`wcol-exec`](../wcol-exec) to keep. It is a crate of
its own so that this module has no planner in it and stays small. The module with the planner is
[`wcol-coordinator-wasm`](../wcol-coordinator-wasm). It is internal to WCOL and is not published.

`wcol-exec` is the only WCOL crate that it is built on, and no crate uses it. The Worker in
`cloudflare/src/node/` loads the module.

## Build

From the root of the repository:

```sh
npm run build:node-wasm
```

This needs the target `wasm32-unknown-unknown`, Binaryen, and a clang that compiles to Wasm, as ZSTD
is C. [CONTRIBUTING.md](../../CONTRIBUTING.md#what-you-need) says how to install them. The build
fails if the module grows past a limit, or exports a function of the planner.

`npm run build:node-wasm:gzip` builds it with the reader of GZIP pages, which it otherwise leaves
out.

## Tests

It has none of its own. `npm test` runs the TypeScript tests, many of which run the built module.
They are skipped if it is not built.
