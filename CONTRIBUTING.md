# Contributing

## Build and test

For the browser or Cloudflare builds, install Node 22.18 or newer, `wasm-opt` from Binaryen,
and a clang that compiles to Wasm: `apt-get install binaryen clang llvm` on Ubuntu, or
`brew install binaryen llvm` on a Mac.

```bash
(cd rust && rustup target add wasm32-unknown-unknown && cargo fetch)
npm ci
npm run build
npm test
npm run test:rust
```

Before sending a change, run the checks CI runs, with one command:

```bash
npm run check:fast   # format and lints only: Rust and TypeScript
npm run check:rust   # format, lints and every Rust test
npm run check        # everything above, the builds, the TypeScript tests, ClickBench on local Workers and the speed gate
```

Run `npm run build:browser && npm run serve:browser` after the build to open the local browser
demo at [localhost:8790](http://localhost:8790/). Drop in a Parquet file or enter its URL.

See the [contributor guidelines](AGENTS.md), [WCOL in a Rust program](docs/arrow.md), and
[codec support](rust/wcol-parquet/docs/pages-and-codecs.md) for the Parquet codecs that are optional.

## Licence

The code is MIT. See [LICENSE](LICENSE).

The MIT licence does not cover the data. `data/hits_subset_500k.parquet` (a 500,000-row sample of the hits table) and the expected answers under `tests/fixtures/golden/` come from the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset, which ClickHouse publishes from anonymised Yandex.Metrica web analytics. They are included here only for testing, under the terms the dataset is published with.
