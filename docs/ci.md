# CI

The repository is public, so GitHub's standard hosted runners cost nothing. Each job below runs
on one of them: 4 vCPUs and 16 GB, on x86-64 (`ubuntu-24.04`) or arm64 (`ubuntu-24.04-arm`).

| Job | Workflow | When | Runners | Fails on |
| --- | --- | --- | --- | --- |
| `rust` | `native.yml` | PRs that can reach the native engine, push to main | x86-64 | lint, a Rust test |
| `check` | `ci.yml` | every PR and push to main | x86-64 | a type error, a test, a Miniflare answer |
| `speed-gate` | `native.yml` | PRs that can reach the native engine, push to main | x86-64 | a counter or instruction count past its slack |
| `answers` | `native.yml` | PRs that can reach the native engine, push to main | x86-64, arm64 | a wrong answer, a refusal, a crash |
| `low-memory` | `native.yml` | PRs that can reach the native engine, push to main | x86-64, arm64 | a query or export killed at a memory limit, a wrong answer, a refusal |
| `add-on`, `install` | `npm.yml` | PRs that change the npm package, a release's tag, by hand | x86-64, arm64, Windows, Alpine on x86-64; for a tag or by hand also macOS, and Alpine on arm64 | a value unlike the JSON's, a leak, an older C library |
| `wheel` | `pypi.yml` | PRs that change the Python package, the dbt adapter or the feature matrix, a release's tag | x86-64, arm64, Windows; macOS for a tag | an answer unlike DuckDB's, a leak, an older C library |
| `package` | `crates.yml` | PRs that change a crate's manifest, by hand | x86-64 | a crate that does not build from its package, a query of the packages that WCOL has no part in |
| `adbc` | `adbc.yml` | PRs that change its crate or [its document](adbc.md) | x86-64 | a line of the document, or a client in Python or Rust, that fails with the library loaded |
| `datafusion` | `datafusion.yml` | PRs that change its crate or what that is built on, a push to main that does | x86-64 | lint, a Rust test |
| `ClickBench beside DataFusion` | `datafusion-bench.yml` | by hand, PRs labelled `datafusion-bench` | x86-64, arm64 | a query that fails, or answers of different numbers of rows; never speed |
| `full hits` | `bench.yml` | push to main, by hand (at any budget), PRs labelled `bench` | x86-64, arm64 | a wrong answer, a refusal, a crash; never speed |
| `analyze` | `codeql.yml` | a release's tag, by hand | x86-64 | nothing it finds: that goes to the Security tab |
| `build` | `pages.yml` | PRs that change the docs or the site, by hand | x86-64 | a docs example that prints something else, a broken link, a type error |

A change to `*.md`, `docs/` and `site/` alone starts only the last: nothing in `ci.yml` or
`native.yml` reads them but the tests of the docs and the site, which `pages.yml` runs too. Merged to
main, it starts none of `ci.yml`, `native.yml` and `bench.yml`.

A PR that changes only those, `src/`, `cloudflare/`, `nodejs/`, `dbt/` or `tests/` does not start
`native.yml` either, unless it changes `tests/fixtures/`, which the Rust tests read. `check` still
builds the Wasm and runs the TypeScript tests. A push to main runs both.

## `rust`

Lint and the Rust tests, with the optional `kmeans`, `iceberg` and `delta` features on, and
`wcol-arrow`'s again ([arrow.md](arrow.md)) with its test of memory. Four of `wcol`'s test
programs run with `alloc-track-native`, where a task that holds more than its floor and grants
fails its query: `row_memory`, `job_plan` and `quantiles`, and the feature matrix, which runs so
alone, as it takes the longest. Then the native
default without any (`npm run test:rust:default`: clippy over `wcol-exec`, `wcol-plan` and `wcol`,
and `wcol-plan`'s unit tests, that `CREATE MODEL` and an Iceberg table are refused, and clippy over
`wcol` as a program embeds it, with no feature at all).

## `check`

The native reducer server and command, the Wasm and Workers build, the typecheck, the TypeScript
lint (`npm run lint:ts`: a promise nobody awaits, an `any`, an unused name; `.oxlintrc.json`) and
`npm test`. Then `npm run clickbench:local`: the real coordinator and node Workers on
Miniflare, as Wasm, against the committed 500k sample, checked against live DuckDB under
`scripts/clickbench-oracle.ts`'s rules. Last, a coordinator built with `iceberg`, and
`tests/iceberg-job.test.ts`, which `npm test` skips on the default one.

## `speed-gate`

The per-PR guard against work regressions: `native_bench`'s counters and cachegrind's
instruction counts on the 500k sample, one thread, against `scripts/speed-gate-baseline.json`.
It checks no answers. See [speed-gate.md](speed-gate.md). Its `speed-gate` artifact holds what the
run measured (`speed-gate.json`) and each query's cachegrind output
(`speed-gate-cachegrind/<query>.out`): `cg_annotate` on the same query's file from two runs shows
by function where their instruction counts differ.

## `answers`

Every ClickBench query natively, on the committed 500k sample, each answer checked against live
DuckDB under the same oracle rules as `check`:

```text
npm run bench:native -- --answers                       # one thread
THREADS=4 NODES=4 npm run bench:native -- --answers     # four threads, four scans
THREADS=4 NODES=4 BUDGET_MIB=384 HINTS='{"hashReducers":4,"targetGroupBytes":65536}' \
  npm run bench:native -- --answers                     # the same, spilling
```

- **Why.** `check` runs the queries as Wasm on one thread. The native host, its threaded
  executor, its memory budget and spill, and arm64 code had no answer checked in CI.
- **Spilling.** Without `--memory` a graph's budget is unbounded, and nothing spills on 500k
  rows. A budget alone cannot make it spill while every query still runs. A sweep on both
  runners, at four threads, found:
  - **Floors.** A graph is refused before any task opens if its tasks' floors exceed the budget.
    The widest are Q22's, which reads URL and Title: 344 MiB at four scans, 206 MiB at two and
    137 MiB at one. Q23's late read and Q28 follow. (This sweep predates planning within the
    budget: the planner now shrinks a graph's reducers and scans to fit it, `docs/native-host.md`
    section 6.)
  - **Spill.** The host sizes each reducer's table to its share of the budget. Only at 96 MiB
    and under do any reducers spill on 500k rows, and only those of Q9, Q13, Q14, Q18, Q31 and
    Q32. At 96 MiB and four scans, 9 queries' floors do not fit. At one scan nothing spills
    above 64 MiB, where Q22, Q23, Q28 and Q39 do not fit.

  So the third configuration keeps a budget, 384 MiB, the smallest round one that holds every
  query's floors at four scans, and gives the reducers the speed gate's tables of 64 KiB
  (`targetGroupBytes`), with four of them. Then 20 queries spill, from 86 KB (Q10) to 50 MB
  (Q18) each, and every query runs.
- **Files at URLs and in S3.** `scripts/remote-answers.sh` starts a small server of files
  (`wcol-remote`'s example `serve_files`) and runs the 43 queries on the sample twice: at a URL
  with four threads, and as an object in S3 from a container limited to 128 MB, with one thread and
  84 MiB of `--memory`. Then the sample is four files of one table, 240 MB, in the same container,
  for two groupings that spill and a sort of text. The server is outside the container, and nothing
  reads its counters. How many requests and bytes a query takes is held by
  `rust/wcol/tests/runtime/remote.rs`, which the `rust` job runs, and the Windows one.
- **The command's size.** The `wcol` command for x86-64 may be 8,900,000 bytes, about 3% over
  what it is. Raise the limit in `native.yml` in the PR that needs it, and say there what the bytes
  are for.
- **What fails.** Any answer that differs, any refusal (every ClickBench query is supported), a
  failed run or a crash. Each configuration runs as a step of its own, after the last even when
  that fails, so one run shows them all.

## `low-memory`

The `wcol` command as it is released, in containers that Linux kills at their memory limit:

- **Exports.** 400 MB of CSV to Parquet, twice, within 96 MB.
- **ClickBench.** The 43 queries on the first 20 of the 100 files that ClickBench splits `hits`
  into (20 million rows, 2.3 GB), each answer checked against live DuckDB
  (`scripts/low-memory-answers.sh`). Once within 512 MB by WCOL's defaults, as a small machine runs
  it: a worker for each CPU, and three quarters of the limit as its budget. Once within 96 MB on one
  thread with a budget of 48 MB, the least that [benchmarks.md](benchmarks.md) says is enough.
- **Why.** The other jobs' budgets make queries spill, but nothing limits what the process and its
  files hold together. Pages written to a spill or an export count towards the limit until they are
  on disk, and Linux can kill the process when they fill it
  ([native-host.md](native-host.md#5-reads-claims-and-spill-io-ownership)). v0.2.0 was killed in 5
  of 6 such exports on these runners.
- **Nothing reads the containers' counters,** as a tool that records its memory would: that has
  Linux count those pages at once, which can save a run that a user's would not survive.
- **What it does not hold.** Speed: it prints each query's time, from the container's start, to
  compare by eye. How much each query spills, and how often it splits, is the speed gate's. Nor the
  kill of v0.2.1's Q32 within 512 MB, which a faster server with all of `hits` met every time and
  these runners never did: not with a slower disk, nor on that server's Linux.

## `add-on` and `install`

The `@wcol/node` npm package (`nodejs/`) and its add-on for each platform. `add-on` builds them, on
Linux against glibc 2.28, the oldest that Node.js 22 runs on, and against the musl of Alpine 3.22,
and keeps them as artifacts. Then its tests run, for musl in `node:22-alpine` (`npm run test:nodejs`
on your machine):

- every query of the feature matrix, the randomized ClickBench list and ClickBench, in rows, in
  typed arrays and as Arrow that `apache-arrow` reads, each value against the `wcol` command's JSON;
- what a query holds: its threads, files and memory when it is unread, read slowly, left early,
  aborted, or forgotten;
- files in S3 and at URLs, from a server that the tests start themselves;
- a connection's queue, for one query at a time and for several, and files that change under it. The
  example server gets ClickBench's 43 queries at once, and no two may run at the same time.

On a PR, `nodejs/test/cost.js` measures what an answer of a million rows costs in JavaScript each
way, and `nodejs/test/connection-cost.js` what a connection saves a query. `install` runs the
packages alone on clean images: Node.js 22, 24 and 26 on Debian and on Alpine, glibc 2.28, and Alpine
3.22 with its own Node.js.

Only a pushed tag publishes to npm, once the maintainer approves. Run by hand, the workflow builds and
tests every platform of a branch or a tag.

## `wheel`

The `wcol` Python package (`python/`): one wheel for each platform, for every CPython from 3.10, as
it uses only the stable ABI. On Linux it is built against glibc 2.28. The wheel is kept as an
artifact and installed into two new environments, where the tests run:

- on the newest Python, with pyarrow, Polars, DuckDB and pandas: every query of the feature matrix
  and the randomized ClickBench list against DuckDB's cached answers, in rows and as Arrow; what each
  library makes of each type; and what a query holds when it is unread, left early or interrupted;
- on Python 3.10 with pytest alone: the same but for Arrow.

A third has the [dbt adapter](../dbt/README.md), on x86-64 Linux and Windows. Its tests build two
small projects with dbt, on files of the machine. `check` in `ci.yml` builds one of them on the
coordinator and nodes, and both hold it to the same answers.

As for npm, it also runs on glibc 2.28.
On a PR, `python/tests/cost.py` measures what an answer of a million rows costs each way.

On your machine, in a virtual environment with `maturin` and what `python/tests/requirements.txt`
names, `npm run test:python` builds the package and runs its tests.

Publishing to PyPI is in the workflow and off, until the repository variable `PYPI_PUBLISH` is `on`.

## `package`

The crates for crates.io, as [RELEASING.md](../RELEASING.md#the-rust-crates) has them. Each is
packaged at the tag's version, or at `0.0.1`, and built from its package. Then a program outside the
repository is built on the packages, with the newest versions of what they need and no `RUSTFLAGS`,
and asks a query of the 500k sample six times over: it fails if `EXPLAIN` shows no part of WCOL's.
The packages are kept as an artifact.

Publishing them is in the workflow and off, until the repository variable `CRATES_PUBLISH` is `on`.

## `full hits`

WCOL natively against DuckDB's CLI on full ClickBench hits (`hits.parquet`, 100M rows, 14.7
GB), on both architectures:

```text
RUNS=5 THREADS=4 BUDGET_GIB=12 KILL_GIB=13 MIN_FREE_GIB=5 \
  npx tsx scripts/native-vs-duckdb.ts hits.parquet
```

- **Why.** Nothing else runs on more than 500k rows, or measures time at all. Runner wall-clock
  varies 10–20% from run to run, but the ratio of two engines timed on one machine within one
  job is far steadier. That ratio is what this job tracks: the gap to DuckDB.
- **When.** It downloads about 15 GB from ClickHouse's public host on each run, and the file is
  too big for the repository's 10 GB Actions cache, so it does not run on every PR. Add the
  `bench` label to a PR to run it there, or run the workflow by hand. A run by hand may give
  both engines another budget and number of runs (`budget_gib`, `runs`):
  `gh workflow run bench.yml --ref <branch> -f budget_gib=0.25 -f runs=3`. Runs at different
  budgets on one branch do not cancel each other.
- **DuckDB.** The official 2.0.1 CLI, the version ClickBench publishes, from its Linux release
  archive (checked by SHA-256).
- **Like for like.** Both engines get 4 threads and 12 GiB, of the runner's 16 GB: ClickBench
  gives DuckDB the whole machine, and the 2 GiB of `native-vs-duckdb.ts`'s default, from laptop
  runs, would measure spill rather than the ClickBench headline. Each query runs in its own
  process per engine, WCOL's then DuckDB's, and each engine's time is the fastest of 5 runs.
  WCOL's process runs the query once more before them, counting its allocations.
- **Metadata, warm on both sides.** Each run plans the query, but neither engine reads or parses
  the file's footer again within its process, as a server that stays up between queries would
  not, and as ClickBench's hot runs allow (it bars result caches, and caches near the end of a
  query's pipeline):
  - DuckDB runs with `SET parquet_metadata_cache=true` (off by default in 2.0.1). Its first run
    reads and parses the footer; the others reuse it while the file's device, inode, size and
    modification time are unchanged.
  - `native_bench` reads and parses the footer once, before the counted run, and its timed runs
    plan from that one. With `--reread-footer` each run reads and parses the footer, as a
    process started for each run would.

  So the fastest of 5 is a warm run for both. From PR #36 until this timing, both read and
  parsed the footer in every run: at efd5f8cb WCOL's Q0 and Q6, which only plan, took 7–8 ms
  on full hits, and DuckDB's Q0 47 ms.
- **Ratios.** Each query's ratio is WCOL's time over DuckDB's, with 10 ms added to both first,
  as ClickBench computes its ratios. WCOL answers Q0 and Q6 from the footer, in its planning
  time: their raw ratios alone would move the geometric mean of 43 a lot.
- **Guards.** A process past 13 GiB resident is killed, as is one past 15 minutes, before it
  can take the runner down; the query's result is then `killed`, with the reason, not a lower
  budget. Both runners have one 145 GB disk with 85 GB or more free (and no `/mnt`), so the
  file and both engines' spill go under `RUNNER_TEMP`. The job checks for 30 GB free first,
  and a run stops when the disk has under 5 GiB.
- **Process measures.** `native-vs-duckdb.ts` reads each engine process's counts from the OS
  after it exits and before it is reaped: on Linux its peak resident (`wait4`) and its bytes
  written and read (`/proc/<pid>/io`). Linux keeps no peak footprint, macOS's process measure,
  so that is empty there.
- **Answers.** WCOL's are checked against DuckDB's answers on full hits, committed in
  `data/oracle-cache/` and keyed as `scripts/cf-production-jobs.ts` keys them. 42 of the 43
  queries are cached. Q17, a grouped `LIMIT` with no `ORDER BY`, has many right answers, and its
  members oracle names WCOL's groups, so it cannot be cached: it is timed but unchecked
  (`uncached`). DuckDB's own answers are only timed.
- **Output.** A table in the run's summary: each query's times, their ratio, the change in that
  ratio from the latest successful run on main, and WCOL's verdict, then the geometric mean of
  the ratios. The results go up as the `bench-x86-64` and `bench-arm64` artifacts, which the next
  run downloads to compare with.
- **What fails.** A wrong answer, a refusal, a WCOL crash or a stopped WCOL run. A DuckDB failure
  is listed in the table but fails nothing: it is not WCOL's to fix. Speed never fails it.
  DuckDB runs each query whatever WCOL's result, so every query has its time.

## `ClickBench beside DataFusion`

The 43 queries on 10 million rows of hits, and on 30 million the ten that WCOL is given only from
that size, in DataFusion alone and accelerated by WCOL
([how it measures](datafusion.md#how-fast-it-is)), with mimalloc and with the system's allocator, as
tables in the run's summary. Then TPC-H's 22 at scale 1, with mimalloc. Speed never fails it.
Compare times within a run, not between runs: the runners differ. By hand:
`gh workflow run datafusion-bench.yml --ref <branch> -f runs=7`.

## `native host`

The native host's own tests and those of files at URLs and in S3 (`cargo test -p wcol -p
wcol-host -p wcol-remote`, with the targets that `native.yml` names), on Windows, which leaves out what `wcol` does
not use (`rust/wcol/src/lib.rs`). `rust` runs them on Linux
with the rest. macOS runs them only as a release is built (below), as GitHub is often short of
macOS runners.

## Release binaries

`.github/workflows/release.yml` builds `wcol` for Linux (x86-64 and arm64), macOS (Apple
silicon) and Windows (x86-64) when a version tag is pushed. It attests the archives and attaches
them, with their SHA-256 sums, to a draft release. x86-64 builds need AVX2. There is no draft
unless every platform gives the same answers to ClickBench's queries on the 500k sample, and the
native host's tests pass on macOS.

```bash
git tag v0.1.4 && git push origin v0.1.4
```

Then write the draft's notes and publish it. [SECURITY.md](../SECURITY.md#verify-a-download) says
how to verify an archive.

## Durations

Measured on 2026-12-18:

| Job | x86-64 | arm64 |
| --- | --: | --: |
| `check` | 10–11 min | |
| `speed-gate` | 2 min | |
| `answers` | 1.7 min | 1.7 min |
| `full hits` | 19.5 min | 17.5 min |

- **`answers`.** The first step builds `native_bench` (about 45 s with the cache). Then the
  three configurations take about 50, 4 and 15 seconds.
- **`full hits`.** Downloading the file takes 2.5 minutes; the queries 14–17. WCOL's process
  runs each query 6 times (one counting, five timed) and DuckDB's 5.
- **Noise.** Two runs of the same code a few hours apart gave the same geometric mean on arm64
  (+0.0%; single queries within about 7%, Q40's 30 ms within 15%). On x86-64 it moved 2.9%,
  and single queries up to 32%: the x86-64 runners' machines vary more from run to run.
