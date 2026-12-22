# WCOL: get through ClickBench's randomized benchmark (Challenger)

Written 2026-12-21. A brief for one agent. Steps 1 to 4 are yours. Step 5 needs the user's go and is listed only so you know where this leads.

## Goal

ClickBench puts every system in a category. For WCOL, a Parquet-only engine, the highest it can reach is **Challenger**. Production needs durable storage with inserts. Most of Challenger's rules are paperwork: a website, a licence, a release and both CPU architectures. The one that needs engineering is this:

> changing benchmark queries or data does not lead to crashes and does not widen the performance gap to the baseline by more than ten times compared to ClickHouse

ClickBench checks it with its randomized benchmark. Your job is to make WCOL pass that check with margin, and prove it by running ClickBench's own harness on our Hetzner box.

You are not trying to answer more queries, or answer them faster. A refused query counts as a slow answer, not a crash. Coverage is a separate piece of work.

## How the randomized benchmark works

Everything below is in the `random/` folder of `ClickHouse/ClickBench`. Pin commit `97554999ef`, its main on 2026-12-21. Read these files yourself; this is a summary.

- **Queries.** A language model writes 100 new queries per run in portable SQL with ClickHouse semantics. They are heavy on joins, `IN`/`EXISTS` subqueries, windows, CTEs and set operations (`generate-queries.py`).
  - A system whose `queries.sql` is byte for byte ClickHouse's gets them unchanged (`translate-queries.py`). Ours is, so WCOL gets the portable SQL as written.
- **Data** (`lib/generate-data.sh`, `lib/make-format.sh`):
  - `clickhouse-obfuscator` makes new data from the original hits, 1 billion rows by default.
  - For `download-hits-parquet-single`, ClickHouse's own Parquet writer writes one `hits.parquet`: snappy, 442,000-row groups (about 2,300 at a billion rows).
  - The three DateTime columns are stored as Int64 seconds and EventDate as UInt16 days, as in the original file.
  - The layout is deliberately not adjusted to any system's limits.
- **Running** (`lib/run-system.sh`, `lib/driver.py`):
  - The entry's own `./query` runs on every query: SQL on stdin, the answer on stdout, the time on the last numeric line of stderr, and a non-zero exit on error.
  - There are 4 workers at once and 3 repeats. Each run has a 600 s limit; a run over it is killed with SIGKILL to its process group.
  - A watchdog runs `./check` every 5 s, and restarts the system when it fails.
  - Published runs use c6a.metal: 192 vCPUs, 384 GiB.
- **Entry overlay.** `random/systems/<system>/` can override any entry file for this benchmark only, without changing the main entry. Examples:
  - `duckdb-parquet/query` prints CSV;
  - `config` can set `TRANSLATE`, `QUERY_SUFFIX` and `QUERY_TABLE`;
  - `notes.md` gives notes to the translator.
- **Answer check** (`lib/validate.py`):
  - It does not parse output. It looks for the reference's cell values, in order, in our stdout, separated only by whitespace, punctuation and borders.
  - Anything may come before the first value. After the last value only a short footer is allowed: `FOOTER_TOKENS = 6`.
  - Number precision, `T` in times, NULL spellings, backslashes and quotes are tolerated. Text between values, such as JSON keys, is not.
  - The reference is ClickHouse.
- **What counts as a crash** (`lib/production.py`, the `crashes` and `check` functions):
  - the watchdog restarted the system;
  - or a failed run's error text matches this pattern:

    ```
    connection (?:refused|reset|closed|lost|aborted)|server closed the connection|
    broken pipe|segmentation fault|sigsegv|core dumped|terminated abnormally|
    terminating connection|unexpected eof|end of file|no route to host|
    could not connect|failed to connect|cannot connect|can't connect|couldn't connect|
    connection to server on socket|the database system is|http 000|empty reply from server|
    remotedisconnected|connectionerror|killed
    ```

    It is case-insensitive.
  - Timeouts are not crashes for Challenger.
- **The 10x rule** (`production.py`, `CHALLENGER_MAX_WIDENING = 10`):
  - The random gap is the geomean over the queries of `(0.01 + our average) / (0.01 + ClickHouse's average)`. ClickHouse here is the `clickhouse` (MergeTree) entry of the same run. A failed query counts as 5 times the slowest correct run of that query in the group.
  - The standard gap is the same ratio on the 43 standard queries: hot runs, the best of tries 2 and 3, from the latest main-benchmark results of our entry and of `clickhouse` on the same machine type.
  - The widening is random gap ÷ standard gap. Over 10 fails.
  - With no standard result on that machine type, the level is "not assessed", which is not a failure.

## Where WCOL is today (origin/main `a289c3b6`, plus draft PR #62)

- **The ClickBench entry** is draft PR #62, branch `clickbench-entry`, head `cd7731b1`, folder `clickbench/wcol/`. Its dry run answered 43 of 43 on x86-64 and arm64.
  - Its `query` runs `native_run hits.parquet "$query"`, a fresh process per query.
  - On that branch, `native_run` with no `--memory` takes three quarters of the memory it may use (physical memory, or the cgroup's `memory.max` where less), or all but 1 GiB of it above 4 GiB.
- **Answers are cut at 100,000 rows.** That's `ROW_CAP` in `rust/wcol/src/bin/native_run.rs`. The answer is then marked truncated. The harness wants the whole answer.
- **Output is JSON.** Nobody has tested whether `validate.py` accepts it.
- **Dates and times print as integers.** The entry reads EventDate as a day number and EventTime as epoch seconds, and prints them that way (`clickbench/wcol/README.md`). ClickHouse prints real dates and times, so any random query that outputs one is graded wrong.
  - WCOL can already type these columns. A job's source takes `"types": {"EventDate": "DATE", "EventTime": "TIMESTAMP_S"}`, parsed at `rust/wcol-plan/src/plan/job.rs:292` and applied in `typed_footer` in `job_plan.rs`.
  - The feature-matrix test reads `hits` this way (`CLICKBENCH_TYPES` in `rust/wcol/tests/runtime/feature_matrix.rs`). `native_run` has no flag for it yet.
- **`length` counts characters,** while ClickHouse counts bytes. Random queries using `length` on non-ASCII text may be graded wrong. Report how many; don't change it.
- **Memory:** four processes at once would each take the entry's whole default budget. If the kernel kills one, bash prints "Killed", which matches the crash pattern.
- **Spill and step-table folders** are named with the process id, so concurrent processes don't collide:
  - `rust/wcol/src/run_native/spill.rs`: `wcol-native-spill-<pid>-<run>` under `TMPDIR`;
  - `rust/wcol/src/native_job.rs`: `wcol-native-steps-<pid>-<job>`.

  Both are removed on drop. A SIGKILL at the 600 s limit skips the drop, so they are left behind and can fill the disk over a long run.
- **WCOL has never read a Parquet file written by ClickHouse's writer.** If the reader trips on it, every query fails.
- **Untested crash risks:**
  - deep nesting overflowing the stack, which aborts with "core dumped" and counts as a crash;
  - a panic on a worker thread hanging the process instead of exiting.
- **The 200 saved random queries** are in `tests/fixtures/features/random-clickbench.jsonl`, taken from the published runs of 2026-12-11. `feature_matrix.rs` runs them against DuckDB's answers, with `KNOWN_GAPS` and `KNOWN_WRONG`.
  - The last count is in #96's title: 108 of 200 match DuckDB, with the dates, windows and joins work together.
  - #98 then fixed nine that failed with `OverHeld` under 1 and 4 GiB budgets (Ra038 and eight more). That matters here, since the overlay gives each process a quarter of the memory.
  - Nobody has counted on main since #97 and #98 merged.

## Rules

Read `/private/tmp/claude-501/s/184434821001/scratchpad/agents/RULES.md` and the repo's `AGENTS.md` before you start; they apply in full. In short:

- **Where you work:** your own worktree `/Users/addmaple/sites/dtonge/wcol-challenger`.
  - Branch `clickbench-random` from `origin/clickbench-entry` for the entry files and `native_run` flags.
  - One branch from `origin/main` per engine fix.
  - Never touch `/Users/addmaple/sites/dtonge/wcol` (the user's checkout) or `/Users/addmaple/sites/dtonge/wcol-cbentry` (#62's worktree).
  - Never `git stash`.
- **Building:** every build and test goes through `/private/tmp/claude-501/s/184434821001/scratchpad/agents/slot.sh`.
  - No local wall-clock timing.
  - Never run DuckDB or ClickHouse on full hits on the Mac. The 500k and 2M samples are fine.
- **Commits and PRs:**
  - Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  - Open draft PRs as `davidgtonge`: run `[ "$(gh api user -q .login)" = davidgtonge ] || gh auth switch --user davidgtonge` first.
  - PR bodies start with "Draft:", say what is unchecked, and end with `🤖 Generated with [Claude Code](https://claude.com/claude-code)`.
  - Never merge, mark ready or enable auto-merge.
- **Sign-off files:** changes in `rust/wcol-parquet` or `rust/wcol-aggregate` need the user's sign-off, file by file. If reading ClickHouse's Parquet needs a reader fix, make it on its own branch, stop, and report the diff. Don't open it for merge.
- **Nothing public:** nothing on `ClickHouse/ClickBench`, no tags or releases, no GCP or AWS.
- **Simplicity:** the user ranks speed, then simple code, then strict memory.
  - No special-casing of benchmark queries.
  - The `native_run` changes should stay under about 80 lines.
  - Each engine fix is small and general.
  - If the overlay's shell scripts pass about 150 lines, stop and report.

## Step 1: measure (no code changes)

1. **Saved random queries:** run the feature-matrix test on current main. Report how many match, how many are known wrong and how many are known gaps, with the gap groups from `KNOWN_GAPS`. This is the number nobody has.
2. **Output format:** make TSVWithNames references with DuckDB on the 500k sample for 20 or so of the saved random queries. Include multi-row answers, strings with tabs, quotes and non-ASCII, NULLs, floats, and dates. Run `validate.py` on `native_run`'s stdout for them, and say whether JSON passes as it is, and if not, what breaks.
3. **Crash text:** match the pattern above against:
   - every error and panic message in `rust/`, including `expect`, `unreachable` and messages built with `format!`;
   - SQL parser errors;
   - real stderr from running all 200 saved queries, plus deliberately broken versions (cut off mid-query, unbalanced brackets, unknown functions).

   List every hit.

Report the numbers. No PR.

## Step 2: the randomized-benchmark overlay

On branch `clickbench-random`, add `clickbench/wcol/random/`. It mirrors what would go upstream as `random/systems/wcol/`.

**`query`** keeps the same contract as the entry's `query`, and:

- **Memory:** sets each process's budget to `max(¾·L', L' − 1 GiB) / W`, where `W` is the number of workers, `L` the available memory and `L' = L − W·128 MiB`.
  - It is the entry's rule (three quarters up to 4 GiB, all but 1 GiB above) after 128 MiB a process for what no budget counts: on the Hetzner grid that was 66–125 MiB over the budget at 512 MiB–1 GiB on one core. On ClickBench's 32 GiB that gives each of 4 processes 7.625 GiB.
  - Available memory is the smaller of physical memory and the cgroup's `memory.max`, so the Hetzner rehearsal behaves like ClickBench's machine.
  - The workers come from `RANDOM_PARALLEL_QUERIES` if the harness exports it, else 4, its default. It reaches `query` on ClickBench's machines: `random/cloud-init.sh.in` exports `RANDOM_PARALLEL_QUERIES='@parallel@'` before calling `run-system.sh`, and `driver.py` starts `./query` with `subprocess.Popen` and no `env=`, so the process inherits it (ClickBench at 97554999ef). `run-system.sh` itself only defaults it (`: "${RANDOM_PARALLEL_QUERIES:=4}"`, not exported), so a hand run without the export falls back to 4 here too.
- **Threads:** passes `--threads max(1, C / W)`, where `C` is the cores it may use (the cgroup's `cpu.max` quota where set, else the online cores). With no `--threads`, `native_run` takes one worker a core, so four processes would each start a worker per core and oversubscribe the machine W times over. Scans follow threads, capped at 128 (#105).
- **Spill files outlive a SIGKILL:** besides the cleanup below, prefer unlinking each spill file right after `native_run` opens it (`rust/wcol/src/run_native/spill.rs`), so a killed process leaves nothing behind; that is the spill review's fix and is not built yet.
- **Spill location:** sets `TMPDIR` to a folder on the data disk, beside `hits.parquet`, never `/tmp`.
- **Cleanup:** before it runs, removes `wcol-native-spill-*` and `wcol-native-steps-*` folders there whose process is no longer alive.
- **Output:** prints the whole answer in a form `validate.py` accepts, following step 1.2.
- **Dates:** reads the date and time columns as typed: EventDate as DATE; EventTime, ClientEventTime and LocalEventTime as TIMESTAMP_S. Check the full list against `make-format.sh`.

**`native_run` changes** (`rust/wcol/src/bin/native_run.rs` only):

- a way to lift the row cap;
- a way to pass source `types`;
- an output format flag, if step 1.2 shows one is needed.

Keep the main entry's behaviour as it is. Separately, check whether the main entry could also use typed columns with all 43 answers still matching DuckDB, and report; don't switch it.

**Tests:** extend `tests/clickbench-entry.test.ts` for the new script, including the stale-folder sweep.

**Done when:** ClickBench's `driver.py` (pinned commit) runs all 200 saved random queries through `clickbench/wcol/random/query` on the 2M sample, 4 workers at once, 3 repeats. Then:

- no run's error text matches the crash pattern;
- no folders are left behind;
- every run that matched DuckDB in step 1 also passes `validate.py`.

Open a draft PR stacked on #62.

## Step 3: crash-proofing the engine

1. **Deep and wide queries.** Generate and run:
   - AND/OR chains of 1,000 terms;
   - brackets nested 200 deep;
   - 100 nested subqueries;
   - 200 UNION ALL branches;
   - a CASE with 500 WHENs;
   - an IN list of 10,000 values.

   Each must answer or refuse with an ordinary error, never overflow the stack or abort. If something overflows, choose the smaller fix: a depth limit refused cleanly at the parser boundary, or planning on a thread with a larger stack. Say why you chose it.
2. **Panics on worker threads.** Find out what the native thread executor (`rust/wcol/src/run_native`) does when a worker panics. The query must end with a non-zero exit and the panic message, not hang until the 600 s limit. Fix it if it hangs.
3. **Error text.** Reword any refusal or parse error from step 1.3 whose wording matches the crash pattern. Never reword a real failure to hide it: a genuine unexpected end of file in the reader is a bug to fix.
4. **Concurrency.** Confirm that four processes on one file share no fixed paths, lock files or other global state.

Each fix is its own small draft PR from `origin/main`, with a test.

## Step 4: rehearsal on the Hetzner box

The user has approved this box (`ssh -o BatchMode=yes cursor-public`, as root) for benchmarking.

**Its rules:**

- It is shared: GitHub runners for `addmaple/turbo`, Docker build containers, and another Claude session. Never touch them.
- Work only under `/root/wcol-bench/challenger`. Keep at least 10 GB free at all times, and never touch swap.
- `/tmp` is tmpfs, so data and spill go under `/root/wcol-bench`.
- There is no `node`; use `python3`, or copy results back to the Mac.
- It has 6 cores (12 threads) and 62 GB. ClickHouse 26.12.2.9 is what `scripts/matrix/setup.sh` on branch `bench-matrix` pins, and `scripts/matrix/` there shows how earlier runs used cgroups v2 limits on this box. Reuse that, don't rebuild it.

**What to do:**

1. Check out ClickBench at `97554999ef`. Build `native_run` on the box from `clickbench-random`, with your step 3 fixes merged into a local branch, for the run only.
2. **Generate data** with their `generate-data.sh` and `make-format.sh` for `download-hits-parquet-single`.
   - Use the seed and `clickhouse_version` of the 2026-12-13 run (`random/results/20261213/e7e121e2-ad41-4775-bd55-0cf3a829055d.json`).
   - Generate 50 million rows from source files 0 to 49. Go to 100 million only if your disk estimate leaves 10 GB free.
   - Delete intermediate files as soon as they are no longer needed.
3. **Queries:** replay the 300 queries of the three newest published runs, none of which are in our saved 200:
   - `20261213/e7e121e2-ad41-4775-bd55-0cf3a829055d.json`
   - `20261214/d43e410c-6611-4dc6-9a24-5833f73b8885.json`
   - `20261215/935b8c59-2002-4f7d-afbb-d95013cb70ff.json`

   `lib/payload.py restore` and `translate-queries.py` show how a run's queries reach a system. WCOL gets them untranslated.
4. **Run:** through `run-system.sh`, run `wcol` (the entry with the `random/` overlay) and `clickhouse` (MergeTree, with its `random/systems/clickhouse/config`).
   - Use 4 workers, 3 repeats and a 600 s limit, inside one cgroup with a fixed CPU and memory limit. Say which limit.
   - The harness makes its own reference answers.
   - DuckDB is optional, for context.
   - **Threads per process:** run the suite twice, with `--threads` at cores ÷ 4 and at cores ÷ 2 per process, the same memory rule in both, interleaved by repeat. Over-allocating threads can only slow a run, never crash it, and a strict quarter leaves cores idle whenever fewer than 4 queries are running (the end of the run, a process starting). Report total and penalized time, per-query p50 and p95, and the share of wall time with fewer than 4 queries running. Keep the faster setting as the overlay's default; if they're within 3%, keep cores ÷ 4.
5. **Standard gap:** run the 43 standard queries, hot (best of tries 2 and 3), for the main WCOL entry and for `clickhouse` (MergeTree), on the standard `hits.parquet`, in the same cgroup. The scaling matrix used `clickhouse-parquet`, so its numbers can't be reused here.
6. **Grade:** compute the level with `production.py`'s own `check()` on these results. Report:
   - crashes, restarts, timeouts, errors, wrong answers and unsupported queries, each with its query id and the reason;
   - the random gap, the standard gap and the widening.
7. **Clean up:** remove the generated data and ClickHouse databases. Copy results and logs to `/private/tmp/claude-501/s/184434821001/scratchpad/challenger/` on the Mac.

If something crashes, fix it as in step 3 and rerun only the affected queries before the full rerun.

## Step 5 (not yours; needs the user's go)

The same rehearsal at a billion rows on a c6a.metal, the machine ClickBench publishes on. It would take about 4 hours and cost about $30. Report anything from steps 1 to 4 that only a billion rows would show, such as row-group count, footer size or spill volume.

## Report

Give it in your final message, plain and short:

- Step 1's numbers.
- Each PR, with its link, what it changes, its line count and its CI state.
- Step 4's grade, with the per-query table of failures.
- What you could not check.
- Any `wcol-parquet` or `wcol-aggregate` diff, file by file.
- Anything you think stands between WCOL and Challenger that this plan missed.
