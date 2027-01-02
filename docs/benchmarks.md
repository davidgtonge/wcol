# Benchmark notes

[The website](https://wcol.dev/benchmarks/) summarizes a recent run. This page records earlier
measurements, including their methods and per-query results. See [CI](ci.md#full-hits) for the
current benchmark command and [workflow runs](https://github.com/davidgtonge/wcol/actions/workflows/bench.yml)
for newer measurements.

## Benchmarks

Every run uses ClickBench's `hits` table: 99,997,497 rows in one 14.8 GB Parquet file. A ratio under 1 means WCOL took less time.

### On CI, against DuckDB 2.0.1

CI's `bench` workflow ([docs/ci.md](ci.md)) runs WCOL and DuckDB 2.0.1, the version ClickBench publishes, on full hits, on GitHub's hosted x86-64 and arm64 runners. It runs on every push to `main`. Both engines get 4 threads and a 12 GiB budget, of the runner's 16 GB. Each query runs in its own process for each engine, and each time is the fastest of 5 runs in that process. Each run plans the query, but neither engine reads or parses the file's footer again: WCOL takes it from its footer cache, and DuckDB runs with `parquet_metadata_cache` on. So the fastest run is a warm one for both, as on a server that stays up between queries, and as ClickBench's hot runs allow. Each query's ratio is WCOL's time over DuckDB's with 10 ms added to both, as ClickBench computes its ratios.

The run below is `main`'s at `f185ecd`, on 2026-12-20: run [50579494962](https://github.com/davidgtonge/wcol/actions/runs/50579494962). Its rows are in [docs/results/ci-full-hits-f185ecd.csv](results/ci-full-hits-f185ecd.csv).

| Runner | CPU | WCOL | DuckDB 2.0.1 | WCOL / DuckDB | Geometric mean, 43 queries | Without Q0 and Q6, 41 queries | WCOL faster on |
|---|---|--:|--:|--:|--:|--:|--:|
| x86-64 | AMD EPYC 9V74 | 56.8 s | 84.4 s | 0.67 | 0.743 | 0.775 | 28 of 43 |
| arm64 | Neoverse-V3 | 35.1 s | 51.4 s | 0.68 | 0.709 | 0.738 | 36 of 43 |

A CI runner is a shared virtual machine with 4 vCPUs and 16 GB, not a dedicated one, and its CPU changes from run to run on both architectures. The x86-64 runners have had AMD EPYC 7763 and 9V74 and Intel Xeon 6975P-C CPUs, and the arm64 runners Neoverse-N2 and Neoverse-V3. Both engines' times change with the CPU, and not by the same amount. The same commit, `f9fbd22`, ran twice on 2026-12-19: on x86-64 it got an AMD EPYC 9V74 and a geometric mean of 0.983 ([50455060846](https://github.com/davidgtonge/wcol/actions/runs/50455060846)), then an AMD EPYC 7763 and 0.924 ([50461590932](https://github.com/davidgtonge/wcol/actions/runs/50461590932)). Wall times on these runners also move 10–20% from run to run. The ratio of two engines timed on the same runner in the same job is far steadier, and it is what CI tracks. Compare ratios within one run, and across runs only on the same CPU.

#### Against the previous point, on the same CPUs

`f185ecd`'s run got different CPUs from the README's previous point, `main`'s run at `d6587cf` on 2026-12-19 ([50466981186](https://github.com/davidgtonge/wcol/actions/runs/50466981186)), which had an AMD EPYC 7763 and a Neoverse-N2. The run before `f185ecd`'s, `main`'s at `dbf2467` later on 2026-12-19 ([50532966896](https://github.com/davidgtonge/wcol/actions/runs/50532966896)), got the same two CPUs as `d6587cf`'s, so it gives the like-for-like comparison. Its rows are in [docs/results/ci-full-hits-dbf2467.csv](results/ci-full-hits-dbf2467.csv), and `d6587cf`'s in [docs/results/ci-full-hits-d6587cf.csv](results/ci-full-hits-d6587cf.csv).

| Runner | CPU | `main` at | WCOL | DuckDB 2.0.1 | Geometric mean, 43 queries | Without Q0 and Q6, 41 queries | WCOL faster on |
|---|---|---|--:|--:|--:|--:|--:|
| x86-64 | AMD EPYC 7763 | `d6587cf` | 103.1 s | 108.7 s | 0.819 | 0.897 | 23 of 43 |
| x86-64 | AMD EPYC 7763 | `dbf2467` | 68.5 s | 106.0 s | 0.717 | 0.752 | 30 of 43 |
| arm64 | Neoverse-N2 | `d6587cf` | 64.6 s | 68.8 s | 0.762 | 0.828 | 28 of 43 |
| arm64 | Neoverse-N2 | `dbf2467` | 42.3 s | 69.3 s | 0.623 | 0.650 | 41 of 43 |

- WCOL's total fell by a third on both runners. Most of the time it saved was on Q28, on the group-bys with many groups Q32, Q18, Q33 and Q34, and on Q17.
- 28 pull requests were merged in between ([the commits](https://github.com/davidgtonge/wcol/compare/d6587cf...dbf2467)). Among them: the footer's statistics and parsing ([#46](https://github.com/davidgtonge/wcol/pull/46), [#49](https://github.com/davidgtonge/wcol/pull/49), [#54](https://github.com/davidgtonge/wcol/pull/54)), the least groups for Q17 ([#51](https://github.com/davidgtonge/wcol/pull/51)), Q28's regular expression ([#52](https://github.com/davidgtonge/wcol/pull/52)) and prefetching in the hash table ([#55](https://github.com/davidgtonge/wcol/pull/55)).
- The timing changed in between, and both changes count against WCOL. At `d6587cf`, WCOL's timed runs left out its footer read and its planning, while DuckDB's included both. [#36](https://github.com/davidgtonge/wcol/pull/36) put both into WCOL's runs, and [#56](https://github.com/davidgtonge/wcol/pull/56) then took the footer read out of both engines' runs. So WCOL's runs now include its planning, and DuckDB's no longer include its footer read. DuckDB's short queries gained most: on x86-64 its Q0 went from 48 ms to 14 ms.
- `f185ecd` adds a change to how Q9 groups ([#58](https://github.com/davidgtonge/wcol/pull/58)) to `dbf2467`. Its run had other CPUs, so it compares only with an earlier run on its x86-64 CPU, an AMD EPYC 9V74: `main` at `9afc7ec`, before [#55](https://github.com/davidgtonge/wcol/pull/55) and [#58](https://github.com/davidgtonge/wcol/pull/58), had a geometric mean of 0.755 ([50529943865](https://github.com/davidgtonge/wcol/actions/runs/50529943865)), against `f185ecd`'s 0.743. The same DuckDB, timed the same way, took 106.0 s in total on `dbf2467`'s EPYC 7763 and 84.4 s on `f185ecd`'s EPYC 9V74.

`d6587cf`'s run was itself the first after three pull requests that cut the cost of decoding and of simple aggregates in scans ([#10](https://github.com/davidgtonge/wcol/pull/10), [#14](https://github.com/davidgtonge/wcol/pull/14), [#21](https://github.com/davidgtonge/wcol/pull/21)). Against `main`'s runs at `f9fbd22` before them, on the same CPUs, they took the geometric mean from 0.924 to 0.819 on x86-64 ([50461590932](https://github.com/davidgtonge/wcol/actions/runs/50461590932)) and from 0.845 to 0.762 on arm64 ([50455060846](https://github.com/davidgtonge/wcol/actions/runs/50455060846), whose rows are in [docs/results/ci-full-hits-f9fbd22.csv](results/ci-full-hits-f9fbd22.csv)). Those runs, like `d6587cf`'s, timed WCOL without its footer read and planning.

What `f185ecd`'s run shows:

- Both runners checked WCOL's answers against DuckDB's, cached in `data/oracle-cache`, and 42 of 43 matched. Q17 was timed but not checked (see [ClickBench coverage](#clickbench-coverage)).
- At 12 GiB neither engine spilled on any query.
- On x86-64 WCOL is faster on 28 queries, and level on Q7, at 50 ms each. It is slower on 14: the exact distinct counts Q4, Q8, Q9, Q10, Q11 and Q13, the group-bys Q15, Q18, Q32 and Q35, the sums over the whole table Q2 and Q29, and Q38 and Q39, which are filtered to one counter. On arm64 it is slower on 7: Q2, Q4, Q8, Q9, Q13, Q35 and Q39.
- Its largest leads are on Q17 (0.04 of DuckDB's time on both runners, below), `REGEXP_REPLACE` (Q28, 0.32 on x86-64), the top-k queries Q23, Q24 and Q26 (0.40 to 0.41), the substring count Q20 (0.53) and Q3 (0.54).
- Q28 alone is 30.4 s of DuckDB's 84.4 s on x86-64. WCOL leads it by 20.8 s, of 27.6 s in total. Without Q28, WCOL's total is still the shorter: 47.2 s against 54.0 s.
- Q17 groups by `UserID, SearchPhrase` with `LIMIT 10` and no `ORDER BY`, so any ten groups are a right answer. Since [#51](https://github.com/davidgtonge/wcol/pull/51), WCOL returns the ten with the least keys, and each scan passes over rows, and whole row groups by their statistics, whose `UserID` cannot be among them. On x86-64 that took 59 ms, against DuckDB's 1,965 ms. Without Q17, the geometric means over 42 queries are 0.800 and 0.758.
- Its largest ratios on x86-64 are Q9 (1.48), Q2 (1.40), Q29 (1.15), Q4 (1.14), Q8 (1.13) and Q39 (1.13). On arm64 they are Q9 (1.26), Q13 (1.17) and Q2 (1.13). Q2 and Q29 are short: on x86-64, 174 ms against 122 ms, and 121 ms against 104 ms.
- It loses the most time on Q9, 0.63 s on x86-64 and 0.23 s on arm64, and on Q18 on x86-64, 0.45 s. No other query costs it more than 0.22 s.
- WCOL's ratio is lower on arm64 than on x86-64 for 28 of the 43 queries. The runners differ in their CPUs as well as their architecture, so this does not say which architecture suits WCOL.

<details>
<summary>Per query, on CI</summary>

Milliseconds, the fastest of 5 runs, at `f185ecd` (run 50579494962). The ratio adds 10 ms to both times. Q0 and Q6 are answered from the Parquet footer.

| Query | x86-64 WCOL | x86-64 DuckDB | Ratio | arm64 WCOL | arm64 DuckDB | Ratio |
|---|--:|--:|--:|--:|--:|--:|
| Q0 | 1 | 10 | 0.55 | 0 | 12 | 0.50 |
| Q1 | 34 | 46 | 0.78 | 26 | 38 | 0.74 |
| Q2 | 174 | 122 | 1.40 | 105 | 92 | 1.13 |
| Q3 | 127 | 243 | 0.54 | 87 | 161 | 0.56 |
| Q4 | 848 | 742 | 1.14 | 485 | 456 | 1.06 |
| Q5 | 955 | 1,272 | 0.75 | 578 | 797 | 0.73 |
| Q6 | 0 | 49 | 0.18 | 0 | 46 | 0.20 |
| Q7 | 50 | 50 | 1.00 | 32 | 38 | 0.87 |
| Q8 | 1,112 | 981 | 1.13 | 632 | 618 | 1.02 |
| Q9 | 1,925 | 1,299 | 1.48 | 1,093 | 863 | 1.26 |
| Q10 | 277 | 260 | 1.06 | 165 | 184 | 0.90 |
| Q11 | 337 | 305 | 1.10 | 200 | 216 | 0.93 |
| Q12 | 1,156 | 1,284 | 0.90 | 708 | 810 | 0.88 |
| Q13 | 1,970 | 1,903 | 1.04 | 1,451 | 1,236 | 1.17 |
| Q14 | 1,311 | 1,407 | 0.93 | 792 | 888 | 0.89 |
| Q15 | 945 | 866 | 1.09 | 537 | 566 | 0.95 |
| Q16 | 2,421 | 2,599 | 0.93 | 1,422 | 1,534 | 0.93 |
| Q17 | 59 | 1,965 | 0.04 | 40 | 1,143 | 0.04 |
| Q18 | 5,216 | 4,768 | 1.09 | 2,753 | 2,789 | 0.99 |
| Q19 | 31 | 50 | 0.69 | 22 | 42 | 0.62 |
| Q20 | 1,369 | 2,600 | 0.53 | 1,047 | 1,937 | 0.54 |
| Q21 | 1,895 | 2,260 | 0.84 | 1,401 | 1,600 | 0.88 |
| Q22 | 2,945 | 4,044 | 0.73 | 2,349 | 2,640 | 0.89 |
| Q23 | 325 | 829 | 0.40 | 242 | 643 | 0.39 |
| Q24 | 100 | 259 | 0.41 | 68 | 176 | 0.42 |
| Q25 | 487 | 781 | 0.63 | 302 | 490 | 0.62 |
| Q26 | 101 | 268 | 0.40 | 65 | 177 | 0.40 |
| Q27 | 1,419 | 2,124 | 0.67 | 1,051 | 1,468 | 0.72 |
| Q28 | 9,645 | 30,408 | 0.32 | 6,007 | 16,941 | 0.35 |
| Q29 | 121 | 104 | 1.15 | 77 | 79 | 0.98 |
| Q30 | 1,110 | 1,448 | 0.77 | 665 | 933 | 0.72 |
| Q31 | 1,248 | 1,629 | 0.77 | 722 | 1,019 | 0.71 |
| Q32 | 4,853 | 4,747 | 1.02 | 2,328 | 2,812 | 0.83 |
| Q33 | 5,367 | 5,536 | 0.97 | 3,379 | 3,433 | 0.98 |
| Q34 | 5,444 | 5,769 | 0.94 | 3,408 | 3,598 | 0.95 |
| Q35 | 976 | 872 | 1.12 | 545 | 526 | 1.04 |
| Q36 | 80 | 89 | 0.90 | 63 | 71 | 0.90 |
| Q37 | 47 | 67 | 0.74 | 46 | 62 | 0.77 |
| Q38 | 44 | 43 | 1.02 | 35 | 38 | 0.94 |
| Q39 | 195 | 172 | 1.13 | 144 | 135 | 1.06 |
| Q40 | 25 | 29 | 0.91 | 15 | 24 | 0.74 |
| Q41 | 24 | 26 | 0.95 | 15 | 23 | 0.76 |
| Q42 | 31 | 33 | 0.94 | 19 | 27 | 0.78 |

</details>

### In 96 MB of memory

WCOL answered all 43 ClickBench queries on the full `hits.parquet` (100 million rows, 14.8 GB) with the memory of each query's process capped at 96 MB, and at 128, 160 and 200 MB. `main` at `5a0c1e4`, 2026-12-22, one worker thread.

| Memory limit | WCOL's budget | Right | All 43 | WCOL's own memory, at most | Spill written, all 43 | Spill on disk, at most |
|--:|--:|--:|--:|--:|--:|--:|
| 200 MB | 128 MB | 43 of 43 | 352 s | 150 MB | 26.4 GB | 5.3 GB |
| 160 MB | 96 MB | 43 of 43 | 396 s | 121 MB | 31.7 GB | 6.2 GB |
| 128 MB | 72 MB | 43 of 43 | 476 s | 93 MB | 36.3 GB | 6.6 GB |
| 96 MB | 48 MB | 43 of 43 | 588 s | 65 MB | 40.1 GB | 7.2 GB |
| 200 MB, again | 128 MB | 43 of 43 | 350 s | 154 MB | 26.4 GB | 5.3 GB |

- The limit is a hard one from Linux (cgroup `memory.max`), with no swap, and it covers the file cache too. WCOL's own memory leaves that cache out, and was read every 50 ms, so a shorter peak could be missed.
- **Reading that figure helped the runs to pass.** It makes Linux count at once the pages not yet on disk, by which it slows a process that writes faster than the disk. With nobody reading it, v0.2.0 was killed on 19 of the 43 at 96 MB. From v0.2.1 WCOL has Linux count them itself: with that, and nothing reading the counters, all 43 were right at 96 MB, in 647 s, on 2026-12-23 ([#301](https://github.com/davidgtonge/wcol/pull/301)).
- What does not fit in memory goes to temporary files, so this needs a disk. The machine was a 6-core AMD Ryzen 5 3600 with local NVMe drives. Other work ran on it at times.
- Each query ran once a pass, one at a time. The answers match DuckDB 2.0.1's. Q17 has an unordered `LIMIT`, so DuckDB counted the groups that WCOL named. Where a `LIMIT` cuts through tied rows, DuckDB was given WCOL's order for the ties.
- Every query's time, memory and spill is in [docs/results/low-memory-5a0c1e4.csv](results/low-memory-5a0c1e4.csv).

#### 21 engines in 96 MB

On 1 January 2027, 21 engines ran ClickBench's 43 queries on the full `hits.parquet` in 96 MB each. WCOL 0.2.3 finished all 43. None of the 20 other engines tried did. The [Benchmarks page](https://wcol.dev/benchmarks/#engines-in-96-mb) has the count for each, and [docs/results/engines-in-96mb.csv](results/engines-in-96mb.csv) has every run, with its settings and how it ended.

- **The limit** was cgroup `memory.max` at 96,000,000 bytes, file cache included, with no swap. For a server, the client ran outside it. Nothing read the memory counters, as that helps a program that writes fast.
- **The machine** had a 6-core AMD Ryzen 5 3600 and local NVMe drives, which also took the temporary files. Each engine ran one query at a time on one worker thread.
- **The queries** were those of each engine's own ClickBench entry. WCOL ran with its 48 MB budget. Most of the others ran with two to ten limits of their own, from 4 to 90 MB. tritium takes nothing under 1 GiB. CedarDB did not start at any limit, so only three queries were tried.
- **A query had up to 300 s,** and Q32 more in iceblood and Krishiv.
- **A query counts as finished** if it finished at any setting. Runs were paused at times for other work on the machine. A pause can help an engine that spills, so a finish counts only if it also happened without one. That took Q5 and Q8 from DataFusion.
- **The seconds in the file are not a speed comparison.** Up to ten of these queries ran side by side, next to other work.
- **iceblood** failed Q5 and Q9 at every setting tried. Written as plain groupings, both finished, with WCOL's answers. Its Q32 finished only with the shortcut `heavy-keys` turned off, in 359 s. As a server, which is how ClickBench runs it, it finished 30.
- **From Python,** DataFusion finished 12 and Polars 15. The page shows their own commands, which finished more.
- **DuckDB** finished 16 here and 19 in [an earlier test](results/low-memory-duckdb-2.0.1.csv) on GitHub's machines.
- **Not tested:** engines that first load the data into tables of their own. PostgreSQL, MySQL and CockroachDB finish all 43 in ClickBench's published results.

### Against ClickHouse, in a lab run

This is one lab run, not a ClickBench submission, and CI does not repeat it. Draft PR [#59](https://github.com/davidgtonge/wcol/pull/59) ran ClickHouse 27.1.1.914, DuckDB 2.0.1 and WCOL on one CI runner per architecture, query by query, at `main`'s `dbf2467` on 2026-12-19 (run [50533226879](https://github.com/davidgtonge/wcol/actions/runs/50533226879)). Each engine ran as ClickBench runs it: the page cache dropped before each query's first of three tries, and the hot time the faster of the second and third. ClickHouse ran as ClickBench's `clickhouse-parquet` entry, one server for a query's three tries, with its default settings. DuckDB ran as `duckdb-parquet`, a new process for each try. WCOL ran in one process for each query's three tries, as a server would, with 4 threads and 12 GiB. The run did not check answers; CI's bench of the same commit did. Its rows are in [docs/results/hot-lab-clickhouse-dbf2467.csv](results/hot-lab-clickhouse-dbf2467.csv).

| Runner | CPU | ClickHouse, hot | WCOL, hot | DuckDB 2.0.1, hot | WCOL / ClickHouse, geometric mean | DuckDB / ClickHouse, geometric mean |
|---|---|--:|--:|--:|--:|--:|
| x86-64 | Intel Xeon 6975P-C | 26.3 s | 55.1 s | 78.1 s | 1.98 | 3.01 |
| arm64 | Neoverse-N2 | 23.3 s | 39.4 s | 65.4 s | 1.62 | 3.08 |

- The geometric means are over all 43 queries, with 10 ms added to each time.
- ClickHouse was faster than WCOL on 41 of 43 queries on x86-64, all but Q25 and Q27, and on 39 on arm64.
- It leads most on group-bys with many groups and on exact distinct counts. On x86-64, WCOL took 5.6 times ClickHouse's time on Q35, 5.1 on Q4, 5.0 on Q15, 3.5 on Q18 and 3.3 on Q13. The same five lead on arm64, at 4.1 to 3.0 times.
- DuckDB started a new process for each try, so its hot times include reading the footer, unlike on CI. The lab's ratios of WCOL to DuckDB are therefore not CI's.

### Older runs

The runs in this section came before the CI runs above, and were made by hand between 2026-12-14 and 2026-12-17: on GCP VMs, on a Mac, and on Cloudflare ([below](#on-cloudflare)). None has been repeated on `main` since, because each needs a VM or a deploy started by hand. `main` has changed since, in the queries it runs and in their speed: the top-k queries Q23, Q24 and Q26, for one, now take under half DuckDB's time on CI, where they took 1.3 to 1.4 times it at `6e309f7` on GCP. So these runs say where WCOL stood on their dates, not where it stands now. The GCP runs' geometric means also leave out Q0 and Q6 and add nothing to the times, unlike CI's.

#### Against DuckDB 2.0.1, on 16 vCPUs

Both engines ran on a GCP `c2d-highcpu-16` VM (AMD EPYC 7B13, 16 vCPUs on 8 cores), each query in its own process, pinned to all 16 vCPUs with 16 threads and an 8 GiB memory budget. Each time is the median of two rounds, each round the fastest of three runs. Only the 33 queries `main` ran then were timed. Every answer from all three WCOL builds matched DuckDB's. The runs are in [docs/results/duckdb-2.0.1-c2d.csv](results/duckdb-2.0.1-c2d.csv).

| WCOL | Timed | Queries | WCOL | DuckDB 2.0.1 | WCOL / DuckDB | Geometric mean, 31 queries | WCOL faster on |
|---|---|--:|--:|--:|--:|--:|--:|
| `fa9c9cc` | 2026-12-16 | 33 | 16.7 s | 12.6 s | 1.33 | 1.17 | 9 of 31 |
| `b26f392` | 2026-12-17 | 33 | 14.5 s | 12.6 s | 1.15 | 1.05 | 12 of 31 |
| `6e309f7` | 2026-12-17 | 33 | 14.2 s | 12.6 s | 1.13 | 0.97 | 12 of 31 |

DuckDB ran on 2026-12-16, paired with `fa9c9cc`. On 2026-12-17 a fresh VM of the same type timed only the two newer WCOL builds, alternating them query by query, so their ratios use the earlier day's DuckDB times.

The two VMs were not identical. ClickBench's own DuckDB script, run on both, was a median 5% faster per query on the second VM, and 9% faster in total over these 33 queries. If the second VM was that much faster, the newer builds' ratios flatter WCOL by about as much. Against that script's DuckDB times on the same VM and day, `6e309f7` takes 1.15 times the total (12.4 s) and 0.89 by geometric mean. That script times DuckDB slower than our harness does, though: on 2026-12-16, the harness's DuckDB times were 0.88 of the script's by geometric mean.

`6e309f7` is `main` with a scan's buffers zeroed by the allocator. It ran as `e6d37c7`, which differs from it only in the speed gate's baseline.

What the table showed:

- `6e309f7` took 0.97 of DuckDB's time by geometric mean. It was faster on 12 of 31 queries: those whose filters keep few rows (Q1, Q7, Q36 to Q38, Q40, Q41), the substring search Q20 (0.64 of DuckDB's time), the text top-k Q25 (0.66), and Q3, Q5 and Q29, which aggregate the whole table into one row.
- WCOL lost the most time on exact distinct counts and on group-bys with many groups: Q13, Q9, Q16, Q32, Q8 and Q31, in that order. Q4, Q8 and Q9 took 1.51 to 1.66 times DuckDB's time, down from 1.96 to 2.17 at `fa9c9cc`.
- On the same VM, `6e309f7` took 2% less time in total than `b26f392`, and 8% less by geometric mean. Most of that was on short queries: Q19, Q24 to Q26, Q36 to Q38, Q40 and Q41 took 16% to 32% less time.

<details>
<summary>Per query, against DuckDB 2.0.1 on 16 vCPUs</summary>

Milliseconds. Q0 and Q6 are answered from the Parquet footer.

| Query | DuckDB 2.0.1 | `fa9c9cc` | `b26f392` | `6e309f7` | `6e309f7` / DuckDB |
|---|--:|--:|--:|--:|--:|
| Q0 | 45 | 0 | 0 | 0 | 0.02 |
| Q1 | 60 | 22 | 21 | 24 | 0.40 |
| Q2 | 82 | 100 | 96 | 98 | 1.20 |
| Q3 | 123 | 132 | 114 | 102 | 0.83 |
| Q4 | 280 | 549 | 422 | 423 | 1.51 |
| Q5 | 447 | 458 | 405 | 417 | 0.93 |
| Q6 | 61 | 0 | 0 | 0 | 0.02 |
| Q7 | 60 | 24 | 24 | 24 | 0.41 |
| Q8 | 350 | 685 | 531 | 534 | 1.53 |
| Q9 | 476 | 1,031 | 788 | 790 | 1.66 |
| Q10 | 137 | 180 | 164 | 168 | 1.23 |
| Q11 | 152 | 201 | 189 | 186 | 1.22 |
| Q12 | 459 | 561 | 499 | 521 | 1.14 |
| Q13 | 662 | 1,170 | 1,116 | 1,114 | 1.68 |
| Q14 | 495 | 611 | 588 | 593 | 1.20 |
| Q15 | 329 | 453 | 390 | 396 | 1.21 |
| Q16 | 837 | 1,270 | 1,079 | 1,094 | 1.31 |
| Q19 | 67 | 105 | 104 | 71 | 1.06 |
| Q20 | 835 | 561 | 564 | 534 | 0.64 |
| Q23 | 455 | 688 | 667 | 608 | 1.34 |
| Q24 | 149 | 283 | 268 | 213 | 1.43 |
| Q25 | 287 | 264 | 260 | 188 | 0.66 |
| Q26 | 150 | 279 | 266 | 214 | 1.42 |
| Q29 | 84 | 160 | 75 | 75 | 0.90 |
| Q30 | 493 | 599 | 545 | 549 | 1.11 |
| Q31 | 590 | 812 | 762 | 773 | 1.31 |
| Q32 | 1,810 | 2,597 | 2,049 | 2,055 | 1.14 |
| Q33 | 2,171 | 2,528 | 2,183 | 2,182 | 1.01 |
| Q36 | 129 | 114 | 116 | 97 | 0.76 |
| Q37 | 119 | 83 | 77 | 53 | 0.45 |
| Q38 | 84 | 80 | 78 | 61 | 0.72 |
| Q40 | 67 | 48 | 50 | 37 | 0.55 |
| Q41 | 63 | 44 | 42 | 32 | 0.50 |

</details>

#### Under memory pressure

These are the latest runs with a small budget, from 2026-12-15. They are against DuckDB 1.3.2 and have not been repeated with 2.0.1. Both engines ran on a GCP `c4n-standard-48-lssd` VM (Intel Xeon Platinum 8581C, local NVMe), each process pinned to 16 cores, WCOL at `a2a62a3`, one run of each query at each budget. Totals cover the 29 queries both engines finished at every budget, and every answer WCOL gave matched DuckDB's. The runs are in [docs/results/duckdb-comparisons.csv](results/duckdb-comparisons.csv).

| Budget | WCOL | DuckDB 1.3.2 | WCOL / DuckDB | WCOL faster on |
|--:|--:|--:|--:|--:|
| 2 GiB | 10.2 s | 27.7 s | 0.37 | 12 of 29 |
| 8 GiB | 10.0 s | 7.37 s | 1.36 | 9 of 29 |
| 16 GiB | 9.85 s | 7.34 s | 1.34 | 10 of 29 |
| 32 GiB | 9.83 s | 7.36 s | 1.34 | 9 of 29 |
| 64 GiB | 9.87 s | 7.43 s | 1.33 | 9 of 29 |

- Cutting the budget from 8 GiB to 2 GiB took WCOL's total from 10.0 s to 10.2 s, and DuckDB's from 7.37 s to 27.7 s.
- On Q32 at 2 GiB, WCOL took 1.9 s and its spill directory peaked at 1.8 GiB. DuckDB took 19.9 s and peaked at 5.7 GiB.
- DuckDB ran out of memory on Q33. WCOL finished it in 13.6 s, spilling.
- WCOL refuses work it cannot do within its budget before it starts. At 2 GiB, `a2a62a3` refused Q24 to Q26, because their tasks' floors came to 2.20 to 2.31 GB, over the 2.15 GB budget. `fb9ece7` (2026-12-15) has since cut those floors, by granting a top-k's kept rows memory as they grow, but these queries have not been rerun at 2 GiB on full hits.

![Total time on 29 ClickBench queries at 16 cores, by memory budget: WCOL 10.2 s at 2 GiB and about 10 s from 8 GiB up; DuckDB 27.7 s at 2 GiB and about 7.4 s from 8 GiB up](results/memory-budget-sweep.svg)

<details>
<summary>Per query, at 8 GiB and 2 GiB</summary>

Milliseconds. Q0 and Q6 are answered from the Parquet footer.

| Query | 8 GiB WCOL | 8 GiB DuckDB | Ratio | 2 GiB WCOL | 2 GiB DuckDB | Ratio |
|---|--:|--:|--:|--:|--:|--:|
| Q0 | 0 | 30 | 0.03 | 0 | 34 | 0.03 |
| Q1 | 15 | 40 | 0.38 | 15 | 54 | 0.28 |
| Q2 | 60 | 56 | 1.07 | 61 | 63 | 0.97 |
| Q3 | 66 | 60 | 1.10 | 72 | 59 | 1.22 |
| Q4 | 558 | 238 | 2.34 | 552 | 240 | 2.30 |
| Q5 | 386 | 347 | 1.11 | 391 | 336 | 1.16 |
| Q6 | 0 | 46 | 0.02 | 0 | 49 | 0.02 |
| Q7 | 16 | 42 | 0.38 | 18 | 47 | 0.38 |
| Q8 | 640 | 316 | 2.03 | 633 | 307 | 2.06 |
| Q9 | 774 | 357 | 2.17 | 813 | 367 | 2.22 |
| Q10 | 111 | 101 | 1.10 | 110 | 103 | 1.07 |
| Q11 | 127 | 112 | 1.13 | 125 | 113 | 1.11 |
| Q12 | 374 | 344 | 1.09 | 429 | 348 | 1.23 |
| Q13 | 666 | 516 | 1.29 | 764 | 951 | 0.80 |
| Q14 | 423 | 362 | 1.17 | 445 | 367 | 1.21 |
| Q15 | 462 | 251 | 1.84 | 460 | 264 | 1.74 |
| Q16 | 919 | 636 | 1.44 | 883 | 1,752 | 0.50 |
| Q19 | 57 | 42 | 1.36 | 57 | 41 | 1.39 |
| Q20 | 435 | 701 | 0.62 | 436 | 719 | 0.61 |
| Q23 | 542 | 401 | 1.35 | 529 | 406 | 1.30 |
| Q24 | 173 | 148 | 1.17 | refused | 148 | |
| Q25 | 163 | 206 | 0.79 | refused | 195 | |
| Q26 | 185 | 105 | 1.76 | refused | 107 | |
| Q29 | 93 | 56 | 1.66 | 92 | 56 | 1.64 |
| Q30 | 450 | 365 | 1.23 | 462 | 359 | 1.29 |
| Q31 | 556 | 413 | 1.35 | 533 | 398 | 1.34 |
| Q32 | 1,944 | 1,126 | 1.73 | 1,939 | 19,881 | 0.10 |
| Q33 | 1,660 | 1,401 | 1.18 | 13,629 | out of memory | |
| Q36 | 113 | 128 | 0.88 | 135 | 126 | 1.07 |
| Q37 | 81 | 111 | 0.73 | 83 | 108 | 0.77 |
| Q38 | 72 | 83 | 0.87 | 84 | 81 | 1.04 |
| Q40 | 48 | 48 | 1.00 | 47 | 50 | 0.94 |
| Q41 | 38 | 45 | 0.84 | 41 | 49 | 0.84 |

</details>

#### On a single core

There is no single-core run on full hits yet. The fewest cores measured is 2, on 2026-12-15: WCOL at `a2a62a3` took 70.0 s over 33 queries, against DuckDB 1.3.2's 57.7 s (run B, under [Earlier runs](#earlier-runs-against-duckdb-132)). That run predates both DuckDB 2.0.1 and the batch hot path. CI checks WCOL's answers on one thread on the sample, but does not time them, and `npm run bench:native` (below) times one thread against DuckDB on one thread, on the samples only.

#### Among ClickBench's published results

ClickBench has published its own results for WCOL since 2026-12-24, and [docs/results/clickbench-published.csv](results/clickbench-published.csv) compares them with DuckDB's and ClickHouse's. What follows is an older estimate, from before that. It covers only part of the benchmark: the 33 queries timed on GCP at `6e309f7`'s code (run as `e6d37c7`) on 2026-12-17, with 16 threads and 8 GiB, [above](#against-duckdb-201-on-16-vcpus). Redoing it needs a GCP run that times all 43. The published results are ClickBench's for the single Parquet file on `c6a.4xlarge` (AMD EPYC, 16 vCPUs, 32 GiB), taken from ClickBench at `d664a895` on 2026-12-17.

To put WCOL on ClickBench's machine, each query's time is scaled by DuckDB 2.0.1's: as run with ClickBench's own script on WCOL's VM on 2026-12-17, and as published for `c6a.4xlarge` on 2026-12-12. Over these 33 queries the published DuckDB took 1.20 times as long as on our VM. Scaled this way, WCOL's 14.2 s becomes 17.5 s. This assumes WCOL gains or loses on ClickBench's machine as DuckDB does, query by query.

ClickBench ranks systems by a hot score: per query, (time + 10 ms) over (the fastest system's time + 10 ms), combined by geometric mean. Over the 33 queries, WCOL ranked 11th of 38 single-file Parquet entries. In ClickBench's default view, which hides enthusiast and tuned entries, it ranked 5th of 22:

| Rank | System | Result date | Hot total, 33 queries | Score, 33 queries |
|--:|---|---|--:|--:|
| 1 | ClickHouse (Parquet, single) | 2026-12-17 | 7.69 s | 1.06 |
| 2 | Polars (SQL, Parquet) | 2026-12-10 | 15.41 s | 1.76 |
| 3 | Polars (Parquet) | 2026-12-10 | 15.81 s | 1.78 |
| 4 | zpq (Parquet, single) | 2026-12-12 | 12.20 s | 2.12 |
| 5 | WCOL `6e309f7`, scaled | 2026-12-17 | 17.52 s | 2.36 |
| 6 | CedarDB (Parquet) | 2026-12-12 | 16.42 s | 2.87 |
| 7 | DuckDB (Parquet, single), 2.0.1 | 2026-12-12 | 14.93 s | 2.89 |
| 8 | Sail (Parquet) | 2026-12-12 | 29.95 s | 2.98 |
| 11 | DataFusion (Parquet, single) | 2026-12-12 | 27.63 s | 3.17 |

The score rewards being fast query by query, not in total. WCOL ranked ahead of DuckDB because, query by query, it was faster on average: 0.89 of DuckDB's time by geometric mean over 31 queries. DuckDB's total was still lower, and it was faster on 17 of the 33.

The caveats are part of the claim:

- Ten queries are missing from this run. Q17, Q18, Q27, Q34, Q35 and Q42 ran on `main` then but were not timed, and Q21, Q22, Q28 and Q39 were not on `main` yet. All ten run on `main` now, and are timed on CI, but not on the VM this ranking is scaled from. ClickBench scores a missing result as a failure, 600 s here. Counted that way, WCOL ranks 25th of 38.
- WCOL's times leave out planning, reading the Parquet footer and starting the process. Adding its planning time keeps both ranks.
- WCOL ran with an 8 GiB budget. ClickBench's machine has 32 GiB, and its entries may use all of it.

The score was pulled down most by Q23, Q24 and Q26, which sort by `EventTime` and keep 10 rows. On them WCOL took 7 to 10 times the fastest time in the default view. Next came Q4 (`COUNT(DISTINCT UserID)`), at 4.6 times. Q23, Q24 and Q26 are now among WCOL's fastest queries relative to DuckDB on CI.

Every entry's score and rank is in [docs/results/clickbench-published-ranking.csv](results/clickbench-published-ranking.csv), and the scaling, query by query, in [docs/results/clickbench-published-bridge.csv](results/clickbench-published-bridge.csv).

#### Earlier runs, against DuckDB 1.3.2

<details>
<summary>Runs A to C, from 2026-12-14 and 2026-12-15</summary>

These compared WCOL with DuckDB 1.3.2, before the batch hot path landed: it builds, packs and hashes group keys a column at a time instead of a row at a time. They are kept as history; run C is the memory pressure run above. Each engine ran each query in its own process, with the same thread count and memory budget, and every answer WCOL gave matched DuckDB's. The runs are in [docs/results/duckdb-comparisons.csv](results/duckdb-comparisons.csv).

| Run | Threads | Budget | Queries | WCOL | DuckDB 1.3.2 | WCOL / DuckDB | WCOL faster on |
|---|--:|--:|--:|--:|--:|--:|--:|
| A | 4 | 1 GiB | 33 | 37.6 s | 30.9 s | 1.22 | 15 |
| A | 4 | 2 GiB | 33 | 29.6 s | 25.8 s | 1.15 | 12 |
| A | 4 | 4 GiB | 33 | 27.3 s | 22.5 s | 1.22 | 11 |
| B | 2 | 8 GiB | 33 | 70.0 s | 57.7 s | 1.21 | 10 |
| B | 4 | 8 GiB | 33 | 36.2 s | 25.7 s | 1.41 | 11 |
| B | 8 | 8 GiB | 33 | 19.5 s | 13.9 s | 1.40 | 10 |
| B | 16 | 8 GiB | 33 | 12.1 s | 8.67 s | 1.40 | 8 |
| C | 16 | 2 GiB | 29 | 10.2 s | 27.7 s | 0.37 | 12 |
| C | 16 | 8 GiB | 29 | 10.0 s | 7.37 s | 1.36 | 9 |

- Run A: a MacBook Air M4 with 24 GB, on 2026-12-14, WCOL at `e91c6ba`, one run of each query, made with `scripts/native-vs-duckdb.ts`.
- Run B: a GCP `c4n-standard-48-lssd` VM (Intel Xeon Platinum 8581C, 24 cores, local NVMe), each process pinned to the given number of cores, on 2026-12-15, WCOL at `a2a62a3`. Each time is the median of two rounds, each round the fastest of three runs.
- Run C: the same VM at 16 cores, on 2026-12-15, WCOL at `a2a62a3`, one run of each query at each budget.

From 2 to 16 cores, WCOL's total fell 5.8 times and DuckDB's 6.7 times (run B). On 4 cores, `perf stat` counted 690 instructions per row on Q4 for WCOL against 249 for DuckDB ([docs/results/instructions-per-row.csv](results/instructions-per-row.csv)). The batch hot path that followed, measured against `c1830da` on the Mac, is in [docs/results/batch-hot-path-ab.csv](results/batch-hot-path-ab.csv).

</details>

## ClickBench coverage

All 43 of ClickBench's queries (Q0 to Q42) run on `main`. They are listed in `scripts/clickbench-queries.tsv`, beside some probes of WCOL's own. Their answers are checked against DuckDB's:

- on the 500,000-row sample, as Wasm on Miniflare on every pull request that changes code (`npm run clickbench:local`, on x86-64), and natively on every one that can reach the native engine: on one thread, on four, and on four within a budget small enough to spill, on x86-64 and arm64 ([docs/ci.md](ci.md));
- on full hits, natively, in CI's bench. In run 50579494962, at `f185ecd`, 42 of 43 matched DuckDB's answers, cached in `data/oracle-cache`, on both runners.

`npm run clickbench:browser` checks them on the sample as the browser plans and runs them, in Node; it is not part of CI.

Q17 has `LIMIT` without `ORDER BY`, so any ten groups are a right answer: its rows are checked as ten distinct groups, each with DuckDB's count (`scripts/clickbench-oracle.ts`). That needs DuckDB on the same file, so on full hits, whose DuckDB answers are cached, Q17 goes unchecked.

Expressions a query groups or aggregates by, such as Q35's `ClientIP - 1`, Q42's `DATE_TRUNC('minute', toDateTime(EventTime))` or Q18's `extract(minute FROM toDateTime(EventTime))`, are columns the scan computes ([docs/scan-task.md](scan-task.md)). Q42's minutes print as seconds since the epoch, UTC. `HAVING` that bounds one `COUNT`, or one `SUM` of whole numbers or `DECIMAL`s, by numbers (Q27's `HAVING COUNT(*) > 100000`) is applied where a reducer holds whole groups, before it ranks them. Other expressions over a group's keys and aggregates, in `SELECT`, `HAVING` or `ORDER BY` (`SUM(x) / COUNT(*)`, `ROUND(AVG(x), 2)`, `HAVING MAX(x) - MIN(x) > 10 OR COUNT(*) < 5`), are computed by the finaliser from each group's final values, before its order and limit, as DuckDB computes them: `/` gives a float, and NULL, division by zero and AND and OR's three-valued logic come out as DuckDB's do. Such a `HAVING` keeps reducers from ranking or cutting groups, since only the finaliser knows which it keeps. `MIN` and `MAX` of a text column compare bytes (Q21, Q22, Q28), and refuse a value past 16 KiB rather than cut it. `REGEXP_REPLACE` (Q28) replaces the first match as DuckDB's RE2 does, with the `regex` crate's engines (`regex-automata`), and refuses `\w`, `\d`, `\s` and `\b`, which RE2 reads as ASCII; a regular expression in `WHERE` runs on the same engines, on each dictionary entry once. `CASE WHEN` (Q39) takes one `WHEN` with a text `THEN` and a text or NULL `ELSE`. The scan computes both as text columns.

Known gaps:

- On Cloudflare, all 43 run ([below](#on-cloudflare)). The older runs there are of `f28ebf9` (2026-12-16), from when `main` ran 39 of the queries. 37 of them ran there. Q9 and Q17 failed: for a JSON answer, the coordinator's finaliser took at most 8 MiB of groups from all the reducers together, and theirs sent more. `main` has since raised that budget to 1 MiB per reducer, and 8 MiB at least (`src/runtime/coordinator/task-errors.ts`), and runs Q21, Q22, Q28 and Q39 as well.
- At 2 GiB on 16 cores, `a2a62a3` refused Q24 to Q26 before starting, because their scans' floors exceeded the budget. `fb9ece7` has since cut those floors, but they have not been rerun at 2 GiB on full hits. They run at 8 GiB, and at 12 GiB on CI.

## On Cloudflare

### Against Athena

On 2027-01-02, `efed9474c` ran all 43 queries on hosted Workers against full hits in R2, each three times in a row, one query at a time. Athena's times are ClickBench's published Athena (single) result of 2026-11-16, for the same single Parquet file. We did not run Athena. Both are what the client saw: for WCOL, from `POST /jobs` to the answer.

| All 43 queries | WCOL | Athena | WCOL / Athena |
|---|--:|--:|--:|
| First try | 93.6 s | 111.0 s | 0.84 |
| The faster of the second and third | 75.6 s | 97.7 s | 0.77 |

- Repeated, WCOL was faster on 35 of 43, and its geometric mean is 0.64 of Athena's. Athena was faster on Q12, Q18, Q20, Q21, Q22, Q32, Q33 and Q34. WCOL loses the most on Q22, at 7.1 s against 3.3 s.
- Against ClickBench's Athena (partitioned), which reads the same data cut into 100 files, WCOL with its one file took 93.6 s against 92.1 s for the first tries, and 75.6 s against 83.2 s repeated.
- All 129 runs finished on their first attempt. 42 queries matched DuckDB's answers. Q17 has many right answers and was not checked.
- The planner used reducer containers for 29 queries and Durable Objects alone for 12. Q0 and Q6 need only the file's footer.
- The deployment was about 6 minutes old, and had answered only Q4. The queries used one set of Durable Objects and containers, which a job leaves for the next: containers wait 5 minutes. So these first tries are not cold starts.
- Queries that overlap, and what a query costs, were not compared.

The runs are in [docs/results/cloudflare-vs-athena-efed947.csv](results/cloudflare-vs-athena-efed947.csv).

### Against Athena, in December 2026

These runs are of older builds, which started fresh Durable Objects and containers for every job. The baseline here is its Athena (single) result of 2026-11-16: per query, the faster of its second and third runs, as ClickBench reports hot times. Athena's times are what its client saw, so WCOL's are too: from `POST /jobs` to the answer, on hosted Workers against full hits in R2. Both WCOL runs used the planner's default choice of reducers. As the warm runs recorded it, 14 queries needed none, 6 used reducer Durable Objects and 17 used containers. The runs are in [docs/results/cloudflare-vs-athena-cold.csv](results/cloudflare-vs-athena-cold.csv) and [docs/results/cloudflare-vs-athena-hot.csv](results/cloudflare-vs-athena-hot.csv).

| WCOL | Date | Queries | WCOL | Athena, hot | WCOL / Athena | Geometric mean | WCOL faster on |
|---|---|--:|--:|--:|--:|--:|--:|
| `f28ebf9` as deployed, cold: the faster of two passes | 2026-12-16 | 37 | 144.3 s | 78.7 s | 1.83 | 1.75 | 3 of 37 |
| `f28ebf9` with a warm pool, hot: the fastest of runs 2 and 3 in either of two passes | 2026-12-16 | 37 | 110.7 s | 78.7 s | 1.41 | 1.31 | 6 of 37 |

As deployed then, every job started fresh Durable Objects and containers. The warm build (`5bd2945`) adds to `f28ebf9` only a pool that keeps node Durable Objects and reducer containers warm between jobs, to time hot runs the way ClickBench does. It was a measurement build and was never on `main`.

The hot figures take each query's fastest of four runs, runs 2 and 3 in each of two passes, where Athena's take the fastest of two. The first pass was much slower than the second: on its own it took 2.40 times Athena's total and 2.05 by geometric mean. The second pass alone took 1.37 times and 1.29, over the 35 queries it finished.

On the warm build, the job's own record gives a server-side time: from when the coordinator has planned the job to its end. By that measure, hot, WCOL took 91.5 s in total, 1.16 times Athena's, 1.01 by geometric mean, and was faster on 16 of 37 queries. This is not a like-for-like comparison, because Athena's times include what the server-side time leaves out: the client, the network, creating the job's coordinator, and planning. Across all 218 warm runs, the client's time less the server-side time had a median of 527 ms.

Two queries were hit by a bug in the warm pool. In the second pass, Q15 and Q31 failed with "Network connection lost", so their hot times come from the slow first pass alone, and are slower than cold. The fix, on the `warm-pool` branch, was never measured. Without those two queries, WCOL hot took 1.30 times Athena's total and 1.24 by geometric mean (server-side, 1.06 and 0.95).

Answers: 32 of the 37 matched DuckDB's cached answers in every run, and none differed. Q18, Q27, Q34, Q35 and Q42 had no cached DuckDB answer on full hits then, so they ran unchecked here; they have been cached since, and match on CI. Q9 and Q17 failed in every pass ([ClickBench coverage](#clickbench-coverage)), and Q21, Q22, Q28 and Q39 were not on `main` yet.

<details>
<summary>Per query, against Athena</summary>

Seconds. "Server-side" is the warm build's hot time from the job's record, which leaves out the client, the network, creating the coordinator and planning.

| Query | Athena, hot | `f28ebf9`, cold | Warm build, hot | Hot / Athena | Warm build, server-side |
|---|--:|--:|--:|--:|--:|
| Q0 | 1.16 | 0.88 | 0.91 | 0.78 | 0.33 |
| Q1 | 2.22 | 2.91 | 1.92 | 0.86 | 1.53 |
| Q2 | 1.64 | 3.21 | 2.52 | 1.54 | 1.89 |
| Q3 | 1.37 | 2.86 | 2.47 | 1.81 | 2.02 |
| Q4 | 1.98 | 3.52 | 2.00 | 1.01 | 1.35 |
| Q5 | 2.01 | 3.67 | 2.20 | 1.09 | 1.62 |
| Q6 | 1.57 | 0.70 | 0.98 | 0.63 | 0.46 |
| Q7 | 1.40 | 2.82 | 2.03 | 1.44 | 1.50 |
| Q8 | 1.89 | 3.52 | 2.26 | 1.19 | 1.67 |
| Q9 | 3.47 | failed | failed | | |
| Q10 | 1.96 | 3.89 | 1.98 | 1.01 | 1.37 |
| Q11 | 1.75 | 4.49 | 2.03 | 1.16 | 1.34 |
| Q12 | 1.91 | 4.38 | 2.69 | 1.41 | 2.05 |
| Q13 | 2.68 | 3.69 | 4.57 | 1.70 | 3.87 |
| Q14 | 2.10 | 3.68 | 2.51 | 1.19 | 1.83 |
| Q15 | 1.74 | 4.44 | 7.04 | 4.05 | 6.43 |
| Q16 | 2.44 | 4.39 | 2.83 | 1.16 | 2.31 |
| Q17 | 2.57 | failed | failed | | |
| Q18 | 3.28 | 5.27 | 4.26 | 1.30 | 3.69 |
| Q19 | 1.67 | 3.14 | 2.36 | 1.41 | 2.00 |
| Q20 | 1.95 | 4.20 | 3.34 | 1.71 | 2.79 |
| Q23 | 3.83 | 9.22 | 6.07 | 1.59 | 5.61 |
| Q24 | 2.00 | 3.34 | 2.92 | 1.46 | 2.49 |
| Q25 | 1.91 | 3.75 | 2.75 | 1.44 | 2.36 |
| Q26 | 1.45 | 3.75 | 2.64 | 1.82 | 2.08 |
| Q27 | 2.77 | 5.12 | 3.48 | 1.26 | 3.05 |
| Q29 | 3.99 | 3.21 | 1.94 | 0.49 | 1.60 |
| Q30 | 2.05 | 5.70 | 4.83 | 2.35 | 4.47 |
| Q31 | 3.00 | 5.98 | 7.53 | 2.51 | 6.95 |
| Q32 | 2.96 | 4.29 | 4.00 | 1.35 | 3.47 |
| Q33 | 2.68 | 6.73 | 4.65 | 1.74 | 4.23 |
| Q34 | 2.89 | 5.37 | 4.80 | 1.66 | 4.23 |
| Q35 | 2.47 | 3.57 | 2.98 | 1.21 | 2.50 |
| Q36 | 1.80 | 3.91 | 2.05 | 1.14 | 1.59 |
| Q37 | 1.59 | 3.13 | 2.03 | 1.27 | 1.50 |
| Q38 | 1.55 | 3.90 | 2.17 | 1.40 | 1.66 |
| Q40 | 1.98 | 3.11 | 1.92 | 0.97 | 1.43 |
| Q41 | 1.55 | 2.71 | 1.62 | 1.05 | 1.17 |
| Q42 | 1.55 | 1.86 | 1.40 | 0.91 | 1.02 |

</details>

### Reducers on Durable Objects alone

Above, the planner sent large group states to containers. These runs, on 2026-12-14, show the same queries' reducers on Durable Objects alone, each within its 128 MB isolate, spilling to R2. Each job ran 32 scan Durable Objects, and every answer matched DuckDB's. Times are what the client saw, and every job started fresh objects. The runs are in [docs/results/cloudflare-hosted.csv](results/cloudflare-hosted.csv).

| Query | 128 reducer Durable Objects, two runs | 64 reducer containers (`basic`) |
|---|--:|--:|
| Q13 | 8.9 s, 11.6 s | 5.1 s |
| Q16 | 12.5 s, 21.4 s | 4.1 s |
| Q32 | 23.1 s, 19.7 s | 6.4 s |
| Q33 | 41.1 s, 44.9 s | 6.4 s |

- These are the four queries whose reducers spill on Durable Objects, run at `fc9a2f2`. On Q33, the 128 reducer objects wrote 2.7 GiB of spill to R2 and read it back in about 17,800 reads; on Q32, 0.9 GiB. The reducers' last phase, where they read their spill back and rebuild each partition, took most of the time: on Q33 the scans were done 9.6 s and 10.3 s into the job, and the reducers finished at 39.2 s and 43.3 s. In that build each reducer waited on one spill read at a time.
- The node Wasm, which runs scans and reducers, has no planner. In the build deployed for these runs it was 1,004,434 bytes, 392,298 gzipped.
