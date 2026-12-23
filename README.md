# WCOL

A lightweight analytical SQL engine for Parquet, written in Rust. The same planner and execution
core run on one thread, across multiple cores, in a browser, and across Cloudflare Durable Objects.

- **Faster than DuckDB.** Up to 1.57× on the full ClickBench workload.
- **Fast cold queries.** First place against ClickHouse and DuckDB in our cold-run benchmark, on both x86-64 and arm64.
- **Fast startup.** 50–60 ms, compared with hundreds of milliseconds for DuckDB and ClickHouse.
- **Low memory.** All 43 ClickBench queries execute within a 1 GiB engine budget, approximately 1.55× faster than DuckDB.
- **Small footprint.** The browser SQL engine compiles to approximately 1.5 MB of compressed WebAssembly.

The performance figures are provisional project benchmarks on four-vCPU CI runners. The full
ClickBench workload uses about 100 million rows in a single 14.8 GB Parquet file.
[Benchmark details](#performance)

[Website](https://wcol.dev/) ·
[Architecture documentation](docs/architecture.md) ·
[Deploy to Cloudflare](docs/deploy.md) ·
[Roadmap](ROADMAP.md)

## Architecture

The planner turns SQL into a graph of streaming tasks. For a partitioned aggregation, scans
combine rows locally and send partial aggregates to reducers by key hash. The finaliser assembles
the result.

```text
SQL → Planner → Parallel scans → Hash-partitioned streams → Reducers → Finaliser
```

- **One execution core.** The Rust tasks are sans I/O. The native host moves buffers within one
  process, Cloudflare streams between Durable Objects over RPC, and the browser runs WebAssembly
  in one Web Worker. On Cloudflare, jobs read Parquet directly from R2 and start compute on demand.
- **Explicit memory budgets.** The native host reserves each task's minimum working memory before
  it starts and grants more as needed. Reducers can spill hash partitions to local disk or R2,
  depending on the host. The browser stops queries that exceed its budget. Backpressure
  limits how much intermediate data waits between tasks.
- **Less data to decode and move.** Parquet statistics let scans skip row groups. Vectorised
  kernels reuse buffers and work on dictionary IDs where possible. Top-k scans can defer reading
  output columns until they know which rows to return.

## Performance

In a warm project CI run at `4319bea7`, with four threads and a 12 GiB engine budget each,
WCOL took **0.688× DuckDB 2.0.1's time on x86-64** and **0.646× on arm64** by geometric mean.
On both runners, 42 answers matched DuckDB. Query 17, which has an unordered `LIMIT`, was
timed only. [Run and per-query results](https://github.com/davidgtonge/wcol/actions/runs/50594760499) ·
[Methodology](docs/ci.md#full-hits) · [Earlier measurements](docs/benchmarks.md)

With four threads and a 1 GiB engine budget each, both engines completed all 43 queries.
The geometric mean of WCOL's time relative to DuckDB's was 0.644 on x86-64 and 0.647 on arm64.
[1 GiB benchmark run](https://github.com/davidgtonge/wcol/actions/runs/50595273163)

The browser size is the combined gzipped size of the two Wasm modules in the default build.
Gzip and ZSTD Parquet decoders are optional.
[Build measurements](https://github.com/davidgtonge/wcol/actions/runs/50594760505)

## Getting started

Install the `wcol` command from source with Rust and a C compiler:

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

From a clone, run a query against the included sample with the Rust toolchain pinned in
[`rust-toolchain.toml`](rust/rust-toolchain.toml).

```bash
cd rust
cargo run --release -p wcol -- \
  ../data/hits_subset_500k.parquet \
  'SELECT RegionID, COUNT(DISTINCT UserID) AS users FROM hits GROUP BY RegionID ORDER BY users DESC LIMIT 10' \
  --memory 1073741824 --threads 4
```

The query prints JSON and reports elapsed time to stderr, from opening the file through
flushing the answer. The memory budget defaults to three quarters of the memory it may use (physical memory, or its
cgroup's `memory.max` where that is less), or all of it but 1 GiB above 4 GiB.
See the [native build notes](docs/native-host.md) and [codec support](rust/wcol-parquet/docs/pages-and-codecs.md)
for older x86-64 Linux CPUs and optional Parquet codecs.

### Build and test

For the browser or Cloudflare builds, install Node 22.12 or newer and `wasm-opt` from Binaryen.

```bash
(cd rust && rustup target add wasm32-unknown-unknown && cargo fetch)
npm ci
npm run build
npm test
npm run test:rust
```

Run `npm run build:browser && npm run serve:browser` after the build to open the local browser
demo at [localhost:8790](http://localhost:8790/). Drop in a Parquet file or enter its URL.

WCOL is experimental and supports a subset of SQL. See the [SQL and job API](docs/job-api.md),
[native host notes](docs/native-host.md), and [contributor guidelines](AGENTS.md).

## License

The code is MIT. See [LICENSE](LICENSE).

The MIT licence does not cover the data. `data/hits_subset_500k.parquet` (a 500,000-row sample of the hits table) and the expected answers under `tests/fixtures/golden/` come from the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset, which ClickHouse publishes from anonymised Yandex.Metrica web analytics. They are included here only for testing, under the terms the dataset is published with.
