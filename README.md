# WCOL

Fast SQL on Parquet files, in very little memory. WCOL is one query engine, written in Rust, that
runs on your machine, in your browser and on Cloudflare.

[Website](https://wcol.dev/) ·
[Playground](https://wcol.dev/playground/) ·
[Docs](https://wcol.dev/docs/) ·
[Architecture documentation](docs/architecture.md) ·
[Deploy to Cloudflare](docs/deploy.md) ·
[Verify a download](SECURITY.md#verify-a-download) ·
[Roadmap](ROADMAP.md)

- **100 million rows in 96 MB of memory.** WCOL answered all 43 ClickBench queries on a 14.8 GB
  file with the whole process held to 96 MB. What does not fit goes to disk.
  [How we measured](docs/benchmarks.md#in-96-mb-of-memory)
- **1.6 to 1.8 times faster than DuckDB** on those 43 queries. [Benchmarks](#benchmarks)
- **Starts in 0.05 seconds.** DuckDB takes 0.15 s, and ClickHouse 0.17 s or more.
- **Runs on Cloudflare.** One query spreads over many Durable Objects and reads Parquet straight
  from R2. Nothing runs between queries. This is the newest part, and still experimental.
- **Runs in a browser tab.** The engine is under 2 MB of WebAssembly, and your file stays on your
  computer.
- **A 2 MB download.** One program for Linux, Mac and Windows, with no server to run.

## Getting started

On Linux, this fetches WCOL and a 60 MB sample file, and runs a query:

```bash
curl -L https://github.com/davidgtonge/wcol/releases/latest/download/wcol-linux-$(uname -m).tar.gz |
  tar xz
curl -LO https://github.com/davidgtonge/wcol/raw/main/data/hits_subset_500k.parquet
wcol-linux-$(uname -m)/wcol hits_subset_500k.parquet \
  "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 5"
```

```text
{"columns":["RegionID","n"],"rows":[[229,235008],[2,89540],[1,21015],[208,17519],[7,10021]]}
18.0 ms, 6 tasks on 6 workers
```

The answer goes to stdout and the time to stderr. The
[latest release](https://github.com/davidgtonge/wcol/releases/latest) also has WCOL for [Macs with
Apple silicon](docs/install.md#mac) and for [Windows](docs/install.md#windows). On x86-64 it needs a CPU with AVX2 (2013 or later), and on Linux
glibc 2.35 (Ubuntu 22.04) or newer.

Or install the `wcol` command from source, with Rust and a C compiler:

```bash
cargo install --git https://github.com/davidgtonge/wcol --locked wcol
wcol file.parquet 'SELECT COUNT(*) FROM t' --table t
```

A query of several tables, or of a table of several files, names them with `--source`:

```bash
wcol --source orders=o1.parquet,o2.parquet --source customer=customer.parquet \
  'SELECT c.name, COUNT(*) AS orders FROM orders o JOIN customer c ON o.custkey = c.custkey GROUP BY c.name'
```

`cargo install` does not read this repository's build settings. On an x86-64 CPU with AVX2, set
`RUSTFLAGS='-C target-cpu=x86-64-v3'` for the instructions the released binaries use.

A table is called `hits` unless `--table` names it. WCOL uses every core, and at most three
quarters of the memory, or all but 1 GiB on a machine with more than 4 GiB. `--threads` and
`--memory` (in bytes) set both. See [the command](docs/command.md).

## What it runs

`GROUP BY`, `HAVING`, `ORDER BY`, `DISTINCT`, `WITH`, subqueries, set operations, window functions,
and joins of several files. Files are Parquet, uncompressed or with Snappy or ZSTD. On your
machine they can also be [CSV](docs/csv.md), which one command turns into Parquet. On Cloudflare a
build option reads [Iceberg tables](docs/job-api.md#iceberg-tables) and appends to them.

[What is supported](https://wcol.dev/docs/#features) lists this for each place WCOL runs, and
[SQL in full](docs/sql.md) has the detail. WCOL is young, and refuses what it cannot run
with an error.

## Benchmarks

ClickBench's 43 queries over 100 million rows in one 14.8 GB Parquet file, run by ClickBench's own
scripts on GitHub's 4-vCPU machines with 16 GB of memory. Lower is better.

| | Cold score | Hot score | Cold total | Hot total | Startup |
|---|--:|--:|--:|--:|--:|
| **x86-64, Intel Xeon 6975P-C** | | | | | |
| WCOL v0.1.3 | 1.17 | 1.83 | 72.1 s | 49.1 s | 0.05 s |
| DuckDB 2.0.1 | 2.00 | 2.94 | 104.5 s | 79.2 s | 0.15 s |
| ClickHouse 27.1.1 | 1.35 | 1.01 | 62.8 s | 31.3 s | 0.17 s |
| **arm64, Neoverse-N2** | | | | | |
| WCOL v0.1.3 | 1.00 | 1.65 | 80.7 s | 37.6 s | 0.05 s |
| DuckDB 2.0.1 | 1.91 | 3.18 | 123.6 s | 66.8 s | 0.15 s |
| ClickHouse 27.1.1 | 3.02 | 1.02 | 129.3 s | 23.4 s | 0.87 s |

The scores follow ClickBench's method over these three systems, and cold times include the startup.
ClickHouse is the fastest once the file is cached. WCOL's answers matched DuckDB's on all 43. These are [our own runs](https://github.com/davidgtonge/wcol/actions/runs/51254344139),
not ClickBench's published results. [The website](https://wcol.dev/benchmarks/) has every query, and
how all three scale from 256 MiB to 32 GiB.

## How it works

The planner turns SQL into a graph of streaming tasks. For a `GROUP BY`, scans combine rows as they
read them and send partial results to reducers by a hash of the key. A last task puts the answer together.

```text
SQL → Planner → Parallel scans → Hash-partitioned streams → Reducers → Finaliser
```

- **One core for every host.** The tasks do no reading or writing themselves. On your machine
  threads pass buffers between them, on Cloudflare Durable Objects stream to each other, and in the
  browser one Web Worker runs them all.
- **A memory budget for every query.** Each task has its least memory before it starts, and more if
  there is some. What does not fit is written to disk, or to R2. In the browser the query stops.
- **Less to read and decode.** Statistics in the file rule out row groups, and text stays as numbers
  from the file's own dictionaries for as long as it can.

[How it works](https://wcol.dev/how-it-works/) shows this with pictures, and
[Architecture](docs/architecture.md) goes into the code.

## Build and test

For the browser or Cloudflare builds, install Node 22.12 or newer, `wasm-opt` from Binaryen,
and a clang that compiles to Wasm: `apt-get install binaryen clang llvm` on Ubuntu, or
`brew install binaryen llvm` on a Mac.

```bash
(cd rust && rustup target add wasm32-unknown-unknown && cargo fetch)
npm ci
npm run build
npm test
npm run test:rust
```

Run `npm run build:browser && npm run serve:browser` after the build to open the local browser
demo at [localhost:8790](http://localhost:8790/). Drop in a Parquet file or enter its URL.

See the [contributor guidelines](AGENTS.md), [WCOL in a Rust program](docs/arrow.md), and
[codec support](rust/wcol-parquet/docs/pages-and-codecs.md) for the Parquet codecs that are optional.

## License

The code is MIT. See [LICENSE](LICENSE).

The MIT licence does not cover the data. `data/hits_subset_500k.parquet` (a 500,000-row sample of the hits table) and the expected answers under `tests/fixtures/golden/` come from the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset, which ClickHouse publishes from anonymised Yandex.Metrica web analytics. They are included here only for testing, under the terms the dataset is published with.
