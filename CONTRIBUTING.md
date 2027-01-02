# Contributing

Bug reports, questions and pull requests are welcome.

## How contributions work

- **One maintainer** ([@davidgtonge](https://github.com/davidgtonge)) reviews and merges every change. There is no promised response time.
- **Open an issue before a large change**: a new feature, a new dependency, or anything that touches the wire between tasks or a hot path. A short description and a yes saves you writing something that cannot be merged. A bug fix or a docs fix needs no issue.
- **AI-assisted contributions are welcome.** Much of WCOL was written by coding agents under supervision. The rule is the same for everyone: you understand every line you send, and you have run it. Say in the pull request which tool helped.
- **Licence.** WCOL is MIT ([LICENSE](LICENSE)). By sending a contribution you agree that it is licensed under the same terms. There is no contributor agreement to sign.
- **Security.** Report a vulnerability privately, as [SECURITY.md](SECURITY.md) says, not in an issue.

## What you need

| Tool | Version | For |
|---|---|---|
| [rustup](https://rustup.rs) | any | Rust. `rust/rust-toolchain.toml` pins 1.94.0 with rustfmt and clippy, and rustup installs it the first time you run `cargo` in `rust/` |
| A C compiler | any | libzstd and mimalloc, which the native build compiles |
| Node.js | 22.18 or newer (`.nvmrc`) | The TypeScript hosts, tests and scripts. Older 22 releases cannot run `scripts/speed-gate.ts` |
| The Wasm target | `rustup target add wasm32-unknown-unknown`, in `rust/` | The browser and Cloudflare builds |
| Binaryen (`wasm-opt`, `wasm-metadce`) and a clang that compiles to Wasm | `apt-get install binaryen clang llvm` on Ubuntu, `brew install binaryen llvm` on a Mac | The same. Apple's own clang has no Wasm backend, so the build uses Homebrew's |
| Python | 3.10 or newer | Only the Python package (`npm run test:python`), the dbt adapter's tests and `wcol-python`'s unit tests |
| valgrind | Linux on x86-64 | Only the speed gate's instruction counts, which CI measures for you |
| Docker | Linux | Only `scripts/remote-answers.sh` and `scripts/low-memory-answers.sh`, which CI runs |
| DuckDB's command line | the version `scripts/feature-matrix-answers.ts` names | Only to write expected answers for new test queries |

To work on the Rust engine alone you need only the first two rows.

On x86-64 Linux and macOS, every native build is for CPUs with AVX2 (x86-64-v3, 2013 and later), as `rust/.cargo/config.toml` says. On an older CPU, set `RUSTFLAGS='-C target-cpu=x86-64'`.

## Build and test

The Rust workspace is in `rust/`; everything else runs from the repository's root. This is the sequence CI runs. The times are from a MacBook Air (M4, 10 cores, 24 GB) limited to four build jobs, with the crates already downloaded. The whole sequence started from an empty `rust/target`, and a later step reuses what an earlier one built. A fresh clone is about 110 MB to download.

`npm run test:rust` takes about 14 minutes because it builds and runs about 1,800 tests in 66 test programs, one after another. To run one test, name its crate and part of its name: `cd rust && cargo test -p wcol-plan --lib sql_parser`.

```bash
# Rust alone: CI's `rust` job.
npm run lint:rust           # cargo fmt --check, and clippy with warnings denied   1 min
npm run test:rust           # every Rust test                                      14 min
npm run test:rust:default   # the build without optional features                  2 min

# The Wasm, the Workers and the TypeScript: CI's `check` job.
(cd rust && rustup target add wasm32-unknown-unknown && cargo fetch)
npm ci                      # seconds once npm has the packages cached
npm run build:native        # the reducer server and the wcol command, debug       2 min
npm run build               # both Wasm modules (release) and the Workers          3 min
npm run typecheck           # 2 s
npm run lint:ts             # 2 s
npm test                    # the TypeScript tests                                 1.5 min
npm run clickbench:local    # ClickBench on local Workers, checked against DuckDB  20 s
```

Or as one command:

```bash
npm run check:fast   # format and lints only, Rust and TypeScript: no build needed
npm run check:rust   # the three Rust steps above
npm run check        # everything above, then the speed gate's counters
```

Run `npm run check:fast` before every push, and `npm run check` (or at least the half you touched) before you open a pull request.

### Skipped tests

`npm test` skips a group of tests when what it needs is not built. A skip is not a pass, and it is easy to miss: a skipped group prints `# SKIP` and its reason on its own line, but the summary's `# skipped` counts single tests only, so three skipped groups can read as `# skipped 1`. Search the output for `SKIP`. These are the reasons you may see:

| Skip reason | Run first |
|---|---|
| `build wcol-reducer-server first` | `npm run build:native` |
| `build the command first` (the docs' examples) | `npm run build:native` |
| `build the Wasm first` | `npm run build` |
| `build the coordinator with iceberg first` | `node scripts/build-split-wasm.mjs coordinator iceberg`. It replaces the default coordinator, so CI runs it last, with `npx tsx --test tests/iceberg-job.test.ts tests/iceberg-append.test.ts`; `npm run build:coordinator-wasm` puts the default back |
| `needs a Python with PyIceberg and DuckDB` | Optional, and CI skips it too |
| `set HITS_URL to read the full hits file` | Optional, and CI skips it too |

After the sequence above, only the last three remain: 444 tests, 443 passing, with the three Iceberg groups and the `HITS_URL` test skipped.

### Other things to run

```bash
npm run build:browser && npm run serve:browser   # the browser demo at http://localhost:8790/
npm run test:nodejs                              # the @wcol/node package (a release build)
npm run test:python                              # the Python package (needs maturin and pytest)
npm run bench:native -- --answers                # every ClickBench answer natively, against DuckDB
```

## What CI checks

[docs/ci.md](docs/ci.md) describes every job. A pull request from a fork runs them all; none needs a secret. The first pull request from a new contributor waits for the maintainer to approve the run.

| Job | What it is | On main, late December 2026 |
|---|---|---|
| `rust` | `lint:rust`, `test:rust`, `wcol-python`'s unit tests, `test:rust:default` | 13–16 min |
| `check` | the `check` sequence above, then the Iceberg and dbt tests | 7–9 min |
| `speed-gate` | counts of work and instructions against a baseline | 3 min |
| `answers` | every ClickBench answer natively, on x86-64 and arm64, and from files at URLs and in S3 | 3–4 min |
| `low memory` | the `wcol` command in containers held to 512 MB and 96 MB, on 20 million rows | 4–6 min |
| `native host (windows-2022)` | the native host's tests on Windows | 2–3 min |

A change to Markdown, `docs/` or `site/` alone runs none of these: `pages.yml` builds the site and runs the docs' tests instead.

- **The speed gate** does not time anything. It counts work that repeats exactly (bytes spilled, rows copied, allocations) and, on CI, instructions executed, and fails when a count grows past its slack against `scripts/speed-gate-baseline.json` ([docs/speed-gate.md](docs/speed-gate.md)). `npm run gate:speed` checks the counters on any machine. If the gate fails and your change is meant to cost that, download the `speed-gate` artifact from the job, commit its `speed-gate.json` as `scripts/speed-gate-baseline.json` in the same pull request, and say why in the description. The baseline changes only in the pull request that moves it.
- **Timed benchmarks** on the full ClickBench data (`bench.yml`) run only on a pull request with the `bench` label. Only the maintainer can set a label, so ask for it in the pull request if you changed a hot path.
- **A red `low memory` job whose failed step is the download** is not your change: it fetches 2.3 GB from ClickHouse's servers on every run. Ask for a rerun.

## Style

The design rules are in [AGENTS.md](AGENTS.md): a pure core with I/O at the edges, one implementation of each concept, explicit types, no allocation or copying on hot paths. They apply to people and to coding agents alike. [docs/crate-layout.md](docs/crate-layout.md) says what each crate owns, and [docs/architecture.md](docs/architecture.md) how a query runs.

- **Commit subjects are plain sentences that say what changed**, with no prefix: "Say which column or table a query names wrongly", "Read gzip-compressed CSV files". The pull request's title is the same kind of sentence.
- **Comments say why**, not what the code does: the invariant, the measurement, the case that broke. Every `unsafe` block has a `// SAFETY:` comment.
- **Tests come with the change.** A bug fix has a test that failed before it. New SQL has cases in `tests/fixtures/features/cases.jsonl`, checked against DuckDB's answers.
- **Formatting** is rustfmt's for Rust. TypeScript has no formatter: follow the file you are in. `.editorconfig` has the basics.
- **Errors have a class** (`refused`, `bad_input`, `retryable` or `bug`), set where the error starts.

See also [WCOL in a Rust program](docs/arrow.md), and [codec support](rust/wcol-parquet/docs/pages-and-codecs.md) for the Parquet codecs that are optional.

## Licence

The code is MIT. See [LICENSE](LICENSE).

The MIT licence does not cover the data. `data/hits_subset_500k.parquet` (a 500,000-row sample of the hits table) and the expected answers under `tests/fixtures/golden/` come from the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset, which ClickHouse publishes from anonymised Yandex.Metrica web analytics. They are included here only for testing, under the terms the dataset is published with.
