# Resource matrix

How WCOL's time and completion change with CPUs and memory, against other analytical engines on
the same machine under the same limits. The charts and tables are in
[benchmarks/README.md](../benchmarks/README.md), generated from the records in
`benchmarks/results/`.

```sh
npm run matrix:report                       # every chart and the report, from the records alone
npm run matrix:import -- <run id>...        # records from earlier GitHub Actions benchmark runs
scripts/matrix/setup.sh <prefix>            # engines, ClickBench's scripts, Node, on a Linux box
npm run matrix:run -- --data hits.parquet --dataset hits --cpus 4 --memory 256MiB,1GiB,8GiB \
  --clickbench <prefix>/clickbench --work <dir> --wcol <prefix>/wcol/<commit>/native_run \
  --wcol-commit <commit> --wcol-bench <prefix>/wcol/<commit>/native_bench \
  --duckdb <prefix>/duckdb/v2.0.1/duckdb \
  --clickhouse <prefix>/clickhouse/26.12.2.9/clickhouse
```

The same runner runs on a dedicated machine, on a cloud VM and on GitHub's runners: the cold
bench's workflow (`.github/workflows/cold-bench.yml`, docs/ci.md) in mode `matrix`, with its
`cpus` and `memory`, on the engines it installs (`setup.sh` installs the same versions elsewhere).

## What a record is

One JSON line per query, engine and configuration (`scripts/matrix/schema.ts`, `SCHEMA_VERSION`),
appended as it finishes; the files are never rewritten. A record carries its machine (CPU model,
vCPUs, memory), its configuration (allocated vCPUs, the physical cores they are on, threads, the
cpuset, the hard memory limit, the engine's own budget), the engine's version, commit and flags,
ClickBench's times (the cold try and the hot tries, and the configuration's startup), its memory
and spill, the machine's load, and a status:

| Status | Meaning |
|---|---|
| `ok` | Every try finished; the answer is checked (`correctness`) |
| `planning_refusal` | The engine refused before running: its floors exceed its budget |
| `out_of_memory` | The engine stopped for memory, or the cgroup's OOM killer stopped it |
| `timeout` | A try passed the timeout; the query's other tries were skipped |
| `unsupported` | The engine cannot run the query |
| `incorrect_answer` | It ran, and its answer differs from DuckDB's reference |
| `execution_failure` | Any other failure, including a query stopped for filling the disk |
| `not_run` | Not attempted (imports: DuckDB after WCOL failed) |

Every failure keeps the engine's own message in `why`; none is dropped.

`methodology` says how the record was measured, so records measured differently are never
compared as if alike: `enforcement` (`cgroup`, a hard limit; `engine_budget`, only the engine's own
setting; `none`), `timing` (`clickbench`: the first try cold, then hot; `fastest_of_n`), the number
of tries, how the cold try was made cold (`evicted`, `dropped`, `none`), and whether the page cache
was charged to the limit.

## Limits, and how they are enforced

`scripts/matrix/run.ts` restarts itself in a systemd scope with the `cpu`, `cpuset`, `io`, `memory`
and `pids` controllers delegated (`systemd-run --scope -p Delegate=...`), moves itself into a
`runner` leaf, and gives every measurement a fresh child cgroup (`scripts/matrix/cgroup.ts`):

- `cpuset.cpus`: the configuration's CPUs. Up to the machine's core count, one hardware thread on
  each of that many distinct physical cores (no SMT sibling shares a core); past it, both threads of
  as many cores as needed (`cpusFor` in `scripts/matrix/plan.ts`). The engine's thread count is the
  vCPU count.
- `memory.max`: the hard limit, with `memory.swap.max` 0 (no swap, whatever the machine's) and
  `memory.oom.group` (an OOM kill takes every process of the engine).
- Every engine process enters the cgroup before it execs (the launcher's `--cgroup`,
  `scripts/launch.ts`), so a server, its clients and every thread are inside; the runner and its
  probes are outside.
- The page cache the engine reads in is charged to its cgroup and counts toward the limit, as on a
  machine with that much memory.

Inside the limit each engine also gets its own budget, the larger of three quarters of it and the
limit less 1 GiB (`budgetOf`, `scripts/matrix/plan.ts`): three quarters up to 4 GiB, where the two
meet, and all but 1 GiB above. What the budget leaves is for what no engine counts: on the Hetzner
grid that reached 66–125 MiB over the budget at 512 MiB–1 GiB on one core and about 68 MiB at
2–4 GiB, and huge pages added 100–200 MiB once the budget reached 4 GiB, so a fixed 1 GiB is
enough above 4 GiB and a quarter would leave memory idle. Every engine gets the same rule, so the
comparison stays fair. Records up to the Hetzner grid of 2026-12-20 used three quarters at every
limit; their `engine_memory_budget_bytes` says which. The budget is set through each engine's own
settings (`scripts/matrix/engines.ts`): WCOL's `--memory`; DuckDB's `memory_limit`, with
`temp_directory` and `max_temp_directory_size`; ClickHouse's `max_memory_usage`, with
`max_bytes_before_external_group_by` and `max_bytes_before_external_sort` at half of it. Spill goes to a directory under the runner's work directory, emptied before every
query. A budget is what the engine aims for; only the cgroup is a limit.

Three memories are recorded, distinct:

- **engine-managed**: what the engine's own accounting allowed (`engine_memory_budget_bytes`);
- **process**: each process's peak resident set (`peak_rss_bytes`, from `wait4`);
- **cgroup**: the kernel's peak for the whole cgroup, page cache included (`memory.peak`), and the
  peaks of its anonymous and file memory (`memory.stat`, polled every 50 ms).

Spill: the peak size of the spill directory (polled), and the bytes the engine's processes wrote
to storage (`/proc/<pid>/io`), per try. The bytes read back cannot be told apart from reads of the
data file, so they are not recorded. WCOL's temporary files have had no name since 44ed0eda, so its
peak reads as zero from that build on: compare the bytes written instead.

The engine's own spill counters (schema 2, `engine_spill_*`): for WCOL, given `--wcol-bench`, one
more run of each query that ran, after its tries and untimed, through `native_bench` from the same
commit in a fresh cgroup with the same limits, threads, scans and budget. It records the bytes its
reducers spilled to runs and read back (both including the blocks WCOL kept in memory rather than
wrote, so they can exceed the process's disk writes), the runs written, and the partitions that
filled the table when read back and were split again (`SpillStats::split`): spill amplification,
which the spill directory's size does not show. `null` for an engine that does not count them, a record
from before schema 2, or a spill run that did not finish. The counts do not change from one run to
the next, so a rerun can leave them out (`--spill-counters no`).

What each try cost besides time (schema 3, `try_costs`), from the cgroup's counters before and
after it: the bytes it read from and wrote to the disk the work directory is on (`io.stat`, the
data file's pages read again as well as the spill, and writeback of dirty pages when it happens),
and the time some or all of its tasks stalled on memory (`memory.pressure`'s totals). Under a tight
limit this is the I/O the limit causes: a hot try reads from disk what its page cache lost. The
work directory, where every engine spills (WCOL's `TMPDIR`, DuckDB's `temp_directory`,
ClickHouse's `tmp_path`), must be on a disk, not tmpfs, whose pages would be memory and which
`io.stat` does not count: the runner refuses one.

Several WCOL builds, or one under several environments (a lab's knobs), run side by side with
`--wcol-variants 'main=<prefix>/wcol/<commit>;B6=<prefix>/wcol/<lab commit>:WCOL_LAB_BITS=6'` in
place of `--wcol`: each is a series of its own, `engine_version` its commit and label, its
environment in `flags`, interleaved with the others a query at a time like any engine.

## Method

ClickBench's (`lib/benchmark-common.sh`), with the other engines' query text and `create.sql` from
a ClickBench checkout at the commit `clickbench/wcol` was written against:

- Each query three tries, the first cold. Before it, the data file's and the engine's pages are
  dropped from the page cache (`POSIX_FADV_DONTNEED` on each file, not a global drop, so a shared
  machine's cache is left alone). Embedded engines (WCOL, DuckDB) run a new process a try; a server
  (ClickHouse) is started for the query inside its cgroup and stopped after.
- Startup: three cold starts, the median (an embedded engine's trivial query through a new process;
  a server's start until it answers).
- The time is the engine's own, as ClickBench records it.
- The engines take turns query by query, the order rotated each query.
- A try past `--timeout` seconds is stopped, the same for every engine, and recorded as a timeout.
  ClickBench itself has no timeout; it is recorded in each record's methodology.
- A cgroup whose memory pressure (`memory.pressure`, `full avg10`) stays at or over 60% for 30 s is
  thrashing: its page cache, its binary's pages among them, is reclaimed and read again, and it can
  crawl for many minutes before the kernel's OOM killer acts. It is stopped and recorded as out of
  memory, as systemd-oomd's defaults would stop it on a machine of that size.
- A query ends at its first failed try; its other tries are skipped.

Answers are checked against DuckDB's (`scripts/matrix/answers.ts`, `scripts/matrix/reference.ts`)
under the oracle's rules (`scripts/clickbench-oracle.ts`): WCOL's exactly, the other engines' after
writing each value one way (dates as days, timestamps as seconds, floats to 12 significant digits).
Rows tied on the ORDER BY keys compare as sets, the last run of ties by its keys only
(`match_at_tie`); where the keys are not selected, only the rows before the last can be compared
(`unchecked`). Q17's arbitrary groups are checked for membership. On full hits the reference is
the cached oracle (`data/oracle-cache`); on other datasets, or for a query not in it, DuckDB
computes and caches it. An engine checked against the catalog's text is checked for what its
dialect means by it: ClickHouse's regular expressions let `.` match a newline, so DuckDB's are
given RE2's `s` flag (`(?s)`) for it, and Q28's few referers with a newline group as ClickHouse
groups them. A wrong value is still wrong: ClickHouse's Q3, `avg` of an `Int64` that overflows,
is recorded as `incorrect_answer`.

A grid that is not every CPU count by every limit is a list of cells, run in its order (`--cells
4x32GiB,4x8GiB,6x2GiB`), so that a run cut short has the cells that matter most. With `--seed <n>`
each query runs on every cell before the next query, the cells and their engines in an order drawn
anew for each query: a disk that slows down during a long run then slows whole queries, not one
cell's total.

Before each configuration (each query, with `--seed`), and after any measurement other work
disturbed, the runner waits for the machine to be quiet: no other CI job (a GitHub runner's
`Runner.Worker`) and under `--max-foreign-cores` of CPU used outside the runner. During each query
it records the load averages, the most CI jobs seen, and the CPU used outside its own cgroup
(`foreign_cpu_cores`); a query that saw another job, or other work using more than that, is marked
`disturbed`, and run once more after the rest of the run; the summary keeps the undisturbed record.
Load averages count the engines' own threads, so they are recorded but not used for that. A query
whose spill takes free disk under `--min-free-gib` is stopped and recorded as failed for it; the run
stops if free disk is under it before a query.

## Charts

`scripts/matrix/report.ts` reads the records in `benchmarks/results` itself, not its subdirectories
(`earlier/` and `lab/` keep runs that are out of the report), groups them by machine and dataset,
and draws, for each, from the records alone (`scripts/matrix/charts.ts`):

- **A**, time against memory limit, per engine, a panel for each CPU count;
- **B**, time against CPUs, at the three memories measured at the most CPU counts. Do not compare
  core counts on the grid of 20-21 December 2026: the disk appears to have changed speed partway
  through that run. Engines within one configuration can still be compared. The run of 22 December
  2026 on the [Scaling page](https://wcol.dev/scaling/#cores) used `--seed`, and its core counts can be;
- **C**, a heatmap per engine of each query's hot time by memory, on one colour scale;
- **D**, WCOL's speedup over each engine (geometric mean of the other's time over WCOL's, each plus
  ClickBench's 10 ms), over the whole workload where both completed every query, else over the
  queries both completed, marked so;
- **E**, queries completed against memory;
- **F**, startup, total cold, ClickBench's cold score, and total hot;
- **G**, peak memory and spill as the limit falls.

Where CPUs vary as well as memory, the report's first table is the grid: a row a memory, a column a
CPU count, and in each cell every engine's total hot time, or how many queries it completed.

A configuration where an engine did not complete every query is drawn apart, below the axis, with
its count; lines join only complete configurations, never across a gap. Filled markers are hard
limits, hollow ones budgets only. Each engine keeps one colour and one marker shape in every chart,
in light and dark themes.

## Imported runs

`scripts/matrix/import.ts` turns earlier GitHub Actions runs (`bench.yml`'s native-vs-DuckDB,
`clickbench-entry.yml`'s dry run, the hot lab, the cold bench in mode `clickbench`) into records,
each labelled with its source and methodology: those had no cgroup limit (`engine_budget`: WCOL's
`--memory` and DuckDB's `memory_limit` only, or `none`), and `bench.yml` kept the fastest of its
tries (`fastest_of_n`). They are drawn with hollow markers and compared only within their own run.
A cold-bench run in mode `matrix` is imported as the records it wrote.

## Adding an engine

An engine is a `Spec` in `scripts/matrix/engines.ts`: its query text, how a query is run with a
configuration's threads, budget and spill directory, how its time and answer are read back, and,
for a server, how it starts. Its install goes in `scripts/matrix/setup.sh` and, at the same
version, in `cold-bench.yml`. Polars and DataFusion run in the cold bench's mode `clickbench` and
are imported from it; they are not yet in the matrix.

## Limits of what can be measured

A machine can only give the CPU counts it has as distinct cores: a 6-core machine measures 1, 2, 4
and 6 physical cores and 12 hardware threads, nothing between 6 and 12 or above. One arch per
machine. GitHub's runners are shared and have 4 vCPUs (on x86, 2 cores with SMT) and 16 GB.
