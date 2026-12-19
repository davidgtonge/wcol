# WCOL

Distributed SQL over Parquet on Cloudflare. A Rust engine, compiled to Wasm, runs inside Workers and Durable Objects. Native Rust reducers run in Cloudflare Containers when a query's group state is too large for Durable Objects.

It runs the 43 ClickBench queries (100M rows, one 14.8 GB Parquet file in R2; see [Status](#status)) with nothing running between queries. Each job wakes the Durable Objects it needs. They hibernate when the job ends, and any containers are destroyed.

```text
POST /jobs ─► coordinator DO ─► plans the SQL into a graph of tasks
                    │
                    ├─► scan DOs        read Parquet from R2 by range, filter, partially aggregate
                    │        │ hash-partitioned streams (DO RPC)
                    ├─► reducer DOs     merge groups; spill sorted runs to R2
                    │   or containers   native reducer, up to the instance's memory, local-disk spill
                    │        │
                    └─► finalizer       sort / limit / format, in the coordinator
```

## What is here

| Path | What it is |
|---|---|
| `rust/wcol-data` | Batches, column views, dictionaries, the catalog and the WCS wire between tasks |
| `rust/wcol-predicate` | Predicate compile and filter kernels |
| `rust/wcol-parquet` | The Sans-I/O Parquet scanner, the footer plan and the Parquet writer |
| `rust/wcol-aggregate` | The group table, aggregates and sketches, the combiner, partial frames, spill and merge |
| `rust/wcol-exec` | The stream pool and its tasks (scan, reduce, finalise), their programs and kernels, and the Wasm exports |
| `rust/wcol-plan` | SQL parser, logical and physical planner, job planning. Runs in the coordinator |
| `rust/wcol` | Native entry points (`run_native`, the benchmark), and the end-to-end Rust tests |
| `rust/wcol-node-wasm` | Wasm for scan and reducer Durable Objects (no planner) |
| `rust/wcol-coordinator-wasm` | Wasm for the coordinator: planning and the finalizer |
| `rust/wcol-reducer-server` | Native hash reducer served over HTTP, for container reducers |
| `src/runtime` | TypeScript host: feeds bytes and streams to the Wasm and runs the task graph. No SQL or column logic |
| `cloudflare/src` | The Workers: the coordinator and node Durable Objects, the container reducer class, the HTTP API |
| `cloudflare/console` | A browser console: submit queries, watch the graph run, see bytes and cost |
| `src/browser` | WCOL in a web page: SQL over one Parquet file, planned and run in a Web Worker |
| `tests` | TypeScript tests, run against the release Wasm |
| `scripts` | Build, deploy and benchmark scripts |
| `docs` | [Architecture](docs/architecture.md), [job API](docs/job-api.md), [deploy](docs/deploy.md), and [illustrated explainers](https://davidgtonge.github.io/wcol/) |

Parquet's Thrift metadata and page decoding come from [`compact-parquet-thrift`](https://crates.io/crates/compact-parquet-thrift) ([source](https://github.com/davidgtonge/compact-parquet-thrift), [explainer](https://davidgtonge.github.io/compact-parquet-thrift/)).

## Build and test

You need Node 22.12 or newer (Wrangler's minimum), the Rust toolchain pinned in `rust/rust-toolchain.toml` (rustup installs it), the `wasm32-unknown-unknown` target, and `wasm-opt` from Binaryen.

```bash
git clone https://github.com/davidgtonge/wcol.git && cd wcol
rustup target add wasm32-unknown-unknown
npm install
(cd rust && cargo fetch)   # the Wasm build runs cargo --offline
npm run build          # both Wasm modules, then both Worker bundles
npm test               # TypeScript tests
npm run test:rust      # Rust tests
npm run typecheck
npm run lint:rust      # rustfmt and clippy
```

`npm run clickbench:local` runs ClickBench queries on Miniflare against a local Parquet file: `data/hits_subset_500k.parquet` by default, or a path passed after `--`. The repository includes that 500k-row sample of the ClickBench hits table.

`npm run build:browser` builds a demo page into `dist/browser` (after `npm run build:wasm`): drop a Parquet file on it or give its URL, and it plans and runs SQL in a Web Worker with the same planner, runner and Wasm, within a memory budget it does not spill past. `npm run serve:browser` serves it at http://localhost:8790/, with `data/` at `/data/`. `npm run clickbench:browser` runs the ClickBench queries the same way in Node and checks them against DuckDB.

`npm run build:node-wasm:gzip` builds the scan Wasm with Parquet gzip pages (codec 2, Common Crawl URL index through CC-MAIN-2025-33), and `npm run build:node-wasm:zstd` with ZSTD pages (codec 6, Common Crawl from CC-MAIN-2026-30); `node scripts/build-split-wasm.mjs node gzip,zstd` builds both. The default node Wasm is Snappy-only, which is what keeps it inside its size budget. The decoders are the `gzip` and `zstd` features of `wcol-parquet`, on by default there: `cargo test -p wcol-parquet` tests them, and `--no-default-features` tests without them. Native builds (`wcol`'s `native` feature) decode ZSTD too; the reducer server does not scan, and leaves it off.

ZSTD is libzstd, C that the `cc` crate compiles, so a build with it needs a C compiler for its target. Natively that is the system's. For the Wasm it is a clang with the WebAssembly backend, which Apple's lacks: on macOS, `brew install llvm`, which the build script then uses; on Ubuntu, `apt-get install clang llvm`. Elsewhere, set `CC_wasm32_unknown_unknown` and `AR_wasm32_unknown_unknown` to a clang and its llvm-ar.

## Deploy to Cloudflare

You need a Cloudflare account with Workers Paid (Durable Objects with SQLite storage, and Containers), an R2 bucket, and Docker running with its buildx plugin. [docs/deploy.md](docs/deploy.md) has the steps and the limits. In short:

1. Set `bucket_name` under `[[r2_buckets]]` in `cloudflare/wrangler.toml` and `cloudflare/wrangler.node.toml`, and upload your Parquet file to it.
2. `npm run build:wasm`. Deploy bundles the Workers and builds the reducer's container binary itself, but takes the Wasm as built.
3. `npx wrangler login`, then `npm run deploy`, which deploys the node Worker, then the coordinator Worker, and waits for the rollout.
4. `npx wrangler secret put WCOL_API_TOKEN --config cloudflare/wrangler.toml`. `/jobs` requires `Authorization: Bearer <token>`, and refuses every job until the secret is set: one request can start hundreds of Durable Objects and containers on your account.

The coordinator's URL serves the console at `/`. Without a token, the console replays recorded runs of some ClickBench queries instead of starting jobs; `scripts/record-console-runs.ts` records them into `cloudflare/console/recordings/`, and the next deploy serves them. A job is a single request. `"bucket": "output"` names the Workers' R2 binding, not the bucket itself:

```bash
curl -X POST "$WCOL_BASE_URL/jobs" \
  -H "authorization: Bearer $WCOL_API_TOKEN" \
  -d '{
    "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
    "sql": "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    "output": { "format": "json" }
  }'
```

`npm run clickbench:cloudflare` runs the ClickBench ladder against a deployment and checks answers against DuckDB. See the script's header for its options.

## Status

WCOL is a research project, not a product. It plans one source table per query: joins and window functions are not supported.

Of ClickBench's 43 queries (numbered Q0–Q42), all 43 run, and `npm run clickbench:local` checks them against DuckDB (as does `npm run clickbench:cloudflare` with `CLICKBENCH_TSV=1`). They are listed in `scripts/clickbench-queries.tsv`, beside extra non-ClickBench probes. Q17 has `LIMIT` without `ORDER BY`, so any ten groups are a right answer: its rows are checked as ten distinct groups, each with DuckDB's count (`scripts/clickbench-oracle.ts`), which needs DuckDB on the same file, so on full hits, whose DuckDB answers are cached, it goes unchecked. Expressions a query groups or aggregates by, such as Q35's `ClientIP - 1`, Q42's `DATE_TRUNC('minute', toDateTime(EventTime))` or Q18's `extract(minute FROM toDateTime(EventTime))`, are columns the scan computes (`docs/scan-task.md`); Q42's minutes print as seconds since the epoch, UTC. `HAVING` takes comparisons of one `COUNT` with integers (Q27's `HAVING COUNT(*) > 100000`), applied where a reducer holds whole groups, before it ranks them. `MIN` and `MAX` of a text column compare bytes (Q21, Q22, Q28), and refuse a value past 16 KiB rather than cut it. `REGEXP_REPLACE` (Q28) replaces the first match as DuckDB's RE2 does, with the `regex` crate's engines (`regex-automata`), and refuses `\w`, `\d`, `\s` and `\b`, which RE2 reads as ASCII; and `CASE WHEN` (Q39) takes one `WHEN` with a text `THEN` and a text or NULL `ELSE`; both are text columns the scan computes. Q21, Q22, Q28 and Q39 are checked natively and against DuckDB on the samples, not yet on Cloudflare.

Contributors, human or AI, should read [AGENTS.md](AGENTS.md), which sets out how the code is meant to be structured.

## License

The code is MIT. See [LICENSE](LICENSE).

The MIT licence does not cover the data. `data/hits_subset_500k.parquet` (a 500,000-row sample of the hits table) and the expected answers under `tests/fixtures/golden/` come from the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset, which ClickHouse publishes from anonymised Yandex.Metrica web analytics. They are included here only for testing, under the terms the dataset is published with.
