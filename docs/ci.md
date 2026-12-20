# CI

The repository is public, so GitHub's standard hosted runners cost nothing. Each job below runs
on one of them: 4 vCPUs and 16 GB, on x86-64 (`ubuntu-24.04`) or arm64 (`ubuntu-24.04-arm`).

| Job | Workflow | When | Runners | Fails on |
| --- | --- | --- | --- | --- |
| `check` | `ci.yml` | every PR and push to main | x86-64 | lint, a test, a Miniflare answer |
| `speed-gate` | `ci.yml` | every PR and push to main | x86-64 | a counter or instruction count past its slack |
| `answers` | `ci.yml` | every PR and push to main | x86-64, arm64 | a wrong answer, a refusal, a crash |
| `full hits` | `bench.yml` | push to main, by hand, PRs labelled `bench` | x86-64, arm64 | a wrong answer, a refusal, a crash; never speed |
| `cold bench` | `cold-bench.yml` | by hand only | x86-64, arm64, or one | an engine's run, or a WCOL answer that differs from DuckDB's; never speed |

## `check`

Lint and the Rust tests, with the optional `kmeans` feature on as the Wasm builds have it,
then the native default without it (`npm run test:rust:no-kmeans`: clippy over `wcol-exec`,
`wcol-plan` and `wcol`, and `wcol-plan`'s unit tests, one of which checks `CREATE MODEL` is
refused). Then the native reducer server, the Wasm and Workers build, the typecheck and
`npm test`. Then `npm run clickbench:local`: the real coordinator and node Workers on
Miniflare, as Wasm, against the committed 500k sample, checked against live DuckDB under
`scripts/clickbench-oracle.ts`'s rules.

## `speed-gate`

The per-PR guard against work regressions: `native_bench`'s counters and cachegrind's
instruction counts on the 500k sample, one thread, against `scripts/speed-gate-baseline.json`.
It checks no answers. See [speed-gate.md](speed-gate.md).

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
    137 MiB at one. Q23's late read and Q28 follow.
  - **Spill.** The host sizes each reducer's table to its share of the budget. Only at 96 MiB
    and under do any reducers spill on 500k rows, and only those of Q9, Q13, Q14, Q18, Q31 and
    Q32. At 96 MiB and four scans, 9 queries' floors do not fit. At one scan nothing spills
    above 64 MiB, where Q22, Q23, Q28 and Q39 do not fit.

  So the third configuration keeps a budget, 384 MiB, the smallest round one that holds every
  query's floors at four scans, and gives the reducers the speed gate's tables of 64 KiB
  (`targetGroupBytes`), with four of them. Then 20 queries spill, from 86 KB (Q10) to 50 MB
  (Q18) each, and every query runs.
- **What fails.** Any answer that differs, any refusal (every ClickBench query is supported), a
  failed run or a crash. The three configurations run as separate steps, each after the last
  even when it fails, so one run shows all three.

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
  `bench` label to a PR to run it there, or run the workflow by hand.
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
  - `native_bench` reads and parses the footer once, before the counted run, and keeps it in
    its footer cache (`native_job::FooterCache`, keyed by the same four and the change time);
    its timed runs take it from there. `--footer-cache 0` keeps none, so that each run reads and
    parses the footer, as a process started for each run would. `--timing` runs no counted run
    and reads no footer first: the process's first timed run reads and parses it (`cold bench`).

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

## `cold bench`

ClickBench's cold and hot runs and its startup time, measured as ClickBench measures them, for
WCOL, DuckDB (Parquet, single) and ClickHouse (Parquet, single), with Polars and DataFusion on
request, one engine after another on one runner (`.github/workflows/cold-bench.yml`). Inputs: the
arch (both, x86-64 or arm64), the engines, threads and a memory limit (both empty by default:
each engine's own default on the whole machine, as on ClickBench).

- **ClickBench's own driver and scripts.** Each engine is a ClickBench entry (`clickbench/wcol`,
  and ClickBench's own at a pinned commit), run by ClickBench's `lib/benchmark-common.sh` as its
  cloud-init runs it (`scripts/clickbench-entry/run.sh`, shared with the entry's dry run). Before
  each query's first try the driver stops a server, syncs, drops the page cache
  (`echo 3 | sudo tee /proc/sys/vm/drop_caches`), and starts the server again; an engine that runs
  a process a query (WCOL, DuckDB, DataFusion) has nothing to stop. Then it runs the query three
  times. Its startup time is the median of three cold starts: a server's launch to its first
  answer, or a process's trivial query through `./query`.
- **Pinned.** ClickBench's installs fetch the latest DuckDB and ClickHouse (a master build); the
  workflow puts DuckDB 2.0.1 and ClickHouse's 26.12.1.2964 release in place first (SHA-256
  checked), and Polars 2.2.0 in the entry's venv, so the installs find them and fetch nothing.
  DataFusion is the 54.0.0 ClickBench's install builds, built once per arch in its own job and
  cached. WCOL's install builds `native_run` at the run's commit. `versions.txt` has them all.
- **The dataset** is `hits_compatible/hits.parquet`, put where ClickBench's download (the
  `athena/` copy, of the same size) finds it whole. The job hashes both and says whether they are
  the same file.
- **Each try, twice over.** A wrapper in front of each entry's `./query`
  (`scripts/cold-bench/query`) records the wall time of the entry's own script, launch to exit,
  and how much of hits.parquet the page cache held as the try started (`fincore`): 0 on a cold try
  shows the drop worked. The driver's own record, the engine's time, is unchanged. Until the
  query loop starts, the wrapper only `exec`s the entry's script, so the startup the driver
  times includes no more of it than that.
- **Three cold times**, kept apart: the engine's own (WCOL: opening the file to the answer
  written); ClickBench's, the engine's plus the startup time, as ClickBench's page adds it; and
  end to end, the wrapper's wall time, plus a server's startup time, since the server started
  before the try. End to end counts each start once; ClickBench's counts WCOL's footer read twice
  (its startup query reads it too).
- **Startup by kind** (`scripts/cold-bench/engine.sh`), each the median of three, beside
  ClickBench's: the binary started to do nothing (`--version`) from dropped caches; `SELECT
  COUNT(*) FROM hits` (Q0, from metadata) through `./query` from dropped caches; and the same with
  the page cache warm but a new engine process (or a restarted server), so the engine holds no
  footer.
- **No result caches.** WCOL and DuckDB keep nothing between processes. ClickHouse's query cache
  is off unless a query asks for it, and its query condition cache keeps MergeTree granules; both
  are set off for the run (`users.d`), and its settings are recorded as the server reports them.
- **WCOL's cold runs, split.** `native_bench --timing`, a process a query after dropping the
  caches: its first run reads and parses the footer, plans and runs, timed whole and in parts; its
  next two take the footer from the process's cache, as a long-lived host would.
- **Answers.** Every WCOL answer from the entry's `./query` against DuckDB's on the same runner
  (`scripts/clickbench-entry/answers.ts`).
- **Output.** `summary.md` (also the run's summary): ClickBench's hot and cold scores among the
  engines and the end-to-end cold score, totals, queries won, startup by kind, the page cache at
  each try's start, each query's times, WCOL's split, answers, the machine and versions, and the
  threads and memory each engine reports. Beside it, every raw file: the driver's logs, its
  `result.csv`, the wrapper's `tries.csv`, ClickBench result files (`<engine>.json`), and
  `tries.csv`, `startup.csv` and `queries.json` with every measure.
- **Not ClickBench's machine.** A runner has 4 vCPUs and 16 GB; ClickBench's c6a.4xlarge has 16
  vCPUs and 32 GiB, and its disk is EBS (`Cold read` in the machine table is the runner's).
- **Mode `matrix`.** The same job, engines and dataset, measured by the resource matrix
  (docs/matrix.md) instead of ClickBench's driver: `scripts/matrix/run.ts` runs each query under a
  hard cgroup limit at each of the `cpus` and `memory` given (WCOL, DuckDB and ClickHouse), checks
  every answer against DuckDB's, records WCOL's own spill counters from `native_bench` (built in
  both modes), and writes its records, charts and report (`results/`, `report/`, also the run's
  summary). `scripts/matrix/import.ts` reads either mode's artifact.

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
