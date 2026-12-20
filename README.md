# WCOL

WCOL is a SQL engine for Parquet, written in Rust. One engine runs natively, on one thread or many; distributed across Cloudflare Durable Objects; and in a web page, in one Web Worker. It keeps to a memory budget in each: natively and on Cloudflare it spills to stay within it, and in the browser it refuses a query that would not fit. It runs all 43 ClickBench queries.

On CI's shared 4-vCPU runners, on the full ClickBench table with 12 GiB of memory, WCOL took 0.82 of DuckDB 2.0.1's time by geometric mean on x86-64, and 0.76 on arm64 (`main` at `d6587cf`, 2026-12-19). Those means count all 43 queries with 10 ms added to each time, as ClickBench scores them. They include Q0 and Q6, which WCOL answers from the Parquet footer; over the other 41 they are 0.90 and 0.83. Below 1, WCOL is faster.

| | Result | Commit, data, date |
|---|---|---|
| ClickBench coverage | All 43 queries run on `main`. On full hits, 42 matched DuckDB's answers on both CI runners; Q17, whose `LIMIT` has no `ORDER BY`, was timed but not checked | `d6587cf`, CI run 50466981186, 2026-12-19 |
| Native, CI x86-64, 4 vCPUs, 12 GiB | 0.819 of DuckDB 2.0.1's time by geometric mean over 43 queries, 0.897 without Q0 and Q6; 103.1 s against 108.7 s in total; faster on 23 of 43 | `d6587cf`, CI run 50466981186 (AMD EPYC 7763), 2026-12-19 |
| Native, CI arm64, 4 vCPUs, 12 GiB | 0.762 over 43 queries, 0.828 without Q0 and Q6; 64.6 s against 68.8 s; faster on 28 of 43 | `d6587cf`, CI run 50466981186 (Neoverse-N2), 2026-12-19 |
| Older: native, 16 vCPUs, 8 GiB | 0.97 of DuckDB 2.0.1's time by geometric mean over 31 queries, 1.13 times its total over 33 | `6e309f7`, GCP `c2d-highcpu-16`, 2026-12-17 |
| Older: native, 16 cores, 2 GiB | 10.2 s over 29 queries, against DuckDB 1.3.2's 27.7 s; DuckDB ran out of memory on Q33, and WCOL finished it | `a2a62a3`, GCP `c4n-standard-48-lssd`, 2026-12-15 |
| Older: among ClickBench's published results | Over 33 queries, scaled to ClickBench's machine: 11th of 38 single-file Parquet entries, and 5th of 22 in ClickBench's default view. Not a submission | `6e309f7`, 2026-12-17; ClickBench at `d664a895` |
| Older: Cloudflare, hot | 1.31 times Athena's hot times by geometric mean and 1.41 times their total, over 37 queries, on a measurement build that kept objects warm | `f28ebf9` with a warm pool, 2026-12-16 |
| Older: Cloudflare, cold, as deployed | 1.75 times Athena's hot times by geometric mean and 1.83 times their total, over 37 queries, every job starting fresh objects | `f28ebf9`, 2026-12-16 |
| Single core | Not measured on full ClickBench data yet | |

The CI run is the newest. The rows marked older were made by hand, on GCP VMs and on Cloudflare, between 2026-12-15 and 2026-12-17, when `main` ran 39 of the 43 queries or fewer. Each needs a VM or a deploy started by hand, and none has been repeated on `main` since. The sections below give each method, and `docs/results/` holds every query of every run, each row naming the run it came from.

The same engine runs in four ways:

- natively, in one process on a server or a laptop, on one thread or on a pool of worker threads;
- compiled to Wasm on Cloudflare: one coordinator Durable Object per job, scans and reducers on node Durable Objects, each in an isolate with 128 MB, and native Rust reducers in Cloudflare Containers when a query's group state is too large for Durable Objects;
- compiled to Wasm in a web page, in one Web Worker, over a Parquet file dropped on the page or read from a URL with range requests.

A browser mode with a Web Worker per slot is planned, not built.

All of them run the same planner, the same task programs and the same kernels. Only the way bytes move between tasks differs: threads in one process natively, Durable Object RPC on Cloudflare, and calls within one worker in the browser.

Memory is a limit the engine keeps. On the native host, every task's floor (what it needs to make progress, spilling included) is reserved from the budget before any task starts, and a plan whose floors do not fit is refused up front. A reducer grows past its floor only when the host grants it more memory; when the host refuses, it spills to local disk. On Cloudflare, each task runs within the size the planner gave it, and reducers spill to R2. The browser does not spill: a query runs within a budget, 1 GiB unless the page sets another, and one whose groups would need more than half of it is refused before it runs.

Nothing runs between queries. A Cloudflare job wakes the Durable Objects it needs, and they hibernate when it ends; containers are destroyed once their output is read. A hibernated Durable Object becomes active again in under 200 ms, so WCOL never keeps objects warm in production.

## Goals

These are goals, not results. Each links to where it stands today.

1. Run all 43 ClickBench queries, wherever WCOL runs. All 43 run natively and match DuckDB. On Cloudflare, the deployed build predates the last four, and 37 of its 39 ran: [ClickBench coverage](#clickbench-coverage).
2. Be competitive with DuckDB, on a single core and on many cores. On CI's 4 vCPUs WCOL is faster by geometric mean on both runners: 0.82 on x86-64 and 0.76 on arm64 over all 43 queries, and 0.90 and 0.83 without the two footer answers. On one core it has not been measured: [Benchmarks](#benchmarks).
3. Run the same engine on memory-constrained Durable Objects as natively: [On Cloudflare](#on-cloudflare).

On CI, WCOL's largest ratios to DuckDB are on group-bys with many groups (Q32, Q18, Q17, Q33) and exact distinct counts (Q9, Q8, Q4, Q13), and the group-bys are where it loses the most time.

## Benchmarks

Every run uses ClickBench's `hits` table: 99,997,497 rows in one 14.8 GB Parquet file. A ratio under 1 means WCOL took less time.

### On CI, against DuckDB 2.0.1

CI's `bench` workflow ([docs/ci.md](docs/ci.md)) runs WCOL and DuckDB 2.0.1, the version ClickBench publishes, on full hits, on GitHub's hosted x86-64 and arm64 runners. It runs on every push to `main`. Both engines get 4 threads and a 12 GiB budget, of the runner's 16 GB. Each query runs in its own process for each engine, and each time is the fastest of 5 runs. Each query's ratio is WCOL's time over DuckDB's with 10 ms added to both, as ClickBench computes its ratios. The run below is `main`'s at `d6587cf`, on 2026-12-19: run [50466981186](https://github.com/davidgtonge/wcol/actions/runs/50466981186). Its rows are in [docs/results/ci-full-hits-d6587cf.csv](docs/results/ci-full-hits-d6587cf.csv).

| Runner | CPU | WCOL | DuckDB 2.0.1 | WCOL / DuckDB | Geometric mean, 43 queries | Without Q0 and Q6, 41 queries | WCOL faster on |
|---|---|--:|--:|--:|--:|--:|--:|
| x86-64 | AMD EPYC 7763 | 103.1 s | 108.7 s | 0.95 | 0.819 | 0.897 | 23 of 43 |
| arm64 | Neoverse-N2 | 64.6 s | 68.8 s | 0.94 | 0.762 | 0.828 | 28 of 43 |

A CI runner is a shared virtual machine with 4 vCPUs and 16 GB, not a dedicated one, and the x86-64 runners' CPU changes from run to run. The same commit, `f9fbd22`, ran twice on 2026-12-19. On x86-64 it got an AMD EPYC 9V74 and a geometric mean of 0.983 ([50455060846](https://github.com/davidgtonge/wcol/actions/runs/50455060846)), then an AMD EPYC 7763 and 0.924 ([50461590932](https://github.com/davidgtonge/wcol/actions/runs/50461590932)); arm64 got Neoverse-N2 both times, at 0.845 and 0.844. Wall times on these runners move 10–20% from run to run. The ratio of two engines timed on the same runner in the same job is far steadier, and it is what CI tracks. Compare ratios within one run, and across runs only on the same CPU.

This run is the first after three pull requests that cut the cost of decoding and of simple aggregates in scans ([#10](https://github.com/davidgtonge/wcol/pull/10), [#14](https://github.com/davidgtonge/wcol/pull/14), [#21](https://github.com/davidgtonge/wcol/pull/21)). The earlier point here is `main`'s run at `f9fbd22`, before them ([50455060846](https://github.com/davidgtonge/wcol/actions/runs/50455060846)), whose rows are in [docs/results/ci-full-hits-f9fbd22.csv](docs/results/ci-full-hits-f9fbd22.csv). On arm64, Neoverse-N2 in both runs, the scan work took the geometric mean from 0.845 to 0.762, most of it on Q19, Q1, Q29 and Q2. On x86-64, against `f9fbd22`'s run on the same EPYC 7763, it went from 0.924 to 0.819.

What the run shows:

- Both runners checked WCOL's answers against DuckDB's, cached in `data/oracle-cache`, and 42 of 43 matched. Q17 was timed but not checked (see [ClickBench coverage](#clickbench-coverage)).
- At 12 GiB neither engine spilled on any query.
- On x86-64 WCOL is faster on 23 queries: the top-k queries Q23 to Q26 (0.39 to 0.66 of DuckDB's time), `REGEXP_REPLACE` (Q28, 0.55), the substring count Q20 (0.68), the text `MIN` Q22 (0.89), six of the seven queries filtered to one counter (Q36 to Q42, but Q39), the two answered from the footer, Q1, Q3, Q19 and Q29, which aggregate or filter the whole table (0.50 to 0.94), and Q5, Q7, Q12 and Q27.
- Q28 alone is 38.8 s of DuckDB's 108.7 s on x86-64. WCOL's 17.4 s lead on it is more than its 5.6 s lead in total, so without Q28 WCOL's total is the longer.
- Its largest ratios on x86-64 are on group-bys with many groups, Q32 (1.60) and Q18 (1.55), and on the exact distinct counts Q9 (1.54), Q8 (1.40) and Q4 (1.34). On arm64 they are Q9 (1.39), Q13 (1.32), Q18 (1.31) and Q33 (1.31).
- It loses the most time on group-bys with many groups: on x86-64, 3.5 s on Q32, 3.4 s on Q18, 2.2 s on Q33 and 2.2 s on Q34.
- WCOL's ratio is lower on arm64 than on x86-64 for 28 of the 43 queries. The runners differ in their CPUs as well as their architecture, so this does not say which architecture suits WCOL.

<details>
<summary>Per query, on CI</summary>

Milliseconds, the fastest of 5 runs. The ratio adds 10 ms to both times. Q0 and Q6 are answered from the Parquet footer.

| Query | x86-64 WCOL | x86-64 DuckDB | Ratio | arm64 WCOL | arm64 DuckDB | Ratio |
|---|--:|--:|--:|--:|--:|--:|
| Q0 | 0 | 48 | 0.17 | 0 | 47 | 0.18 |
| Q1 | 41 | 93 | 0.50 | 25 | 79 | 0.39 |
| Q2 | 226 | 187 | 1.20 | 129 | 138 | 0.94 |
| Q3 | 174 | 353 | 0.51 | 113 | 208 | 0.56 |
| Q4 | 1,301 | 971 | 1.34 | 821 | 690 | 1.19 |
| Q5 | 1,357 | 1,750 | 0.78 | 777 | 1,099 | 0.71 |
| Q6 | 0 | 97 | 0.09 | 0 | 84 | 0.11 |
| Q7 | 61 | 98 | 0.66 | 33 | 81 | 0.48 |
| Q8 | 1,745 | 1,243 | 1.40 | 1,128 | 902 | 1.25 |
| Q9 | 2,716 | 1,761 | 1.54 | 1,753 | 1,255 | 1.39 |
| Q10 | 412 | 375 | 1.10 | 246 | 273 | 0.91 |
| Q11 | 477 | 437 | 1.09 | 295 | 319 | 0.93 |
| Q12 | 1,676 | 1,708 | 0.98 | 1,087 | 1,137 | 0.96 |
| Q13 | 3,291 | 2,540 | 1.29 | 2,424 | 1,832 | 1.32 |
| Q14 | 1,898 | 1,874 | 1.01 | 1,238 | 1,255 | 0.99 |
| Q15 | 1,460 | 1,123 | 1.30 | 915 | 803 | 1.14 |
| Q16 | 3,589 | 3,289 | 1.09 | 2,296 | 2,355 | 0.98 |
| Q17 | 3,553 | 2,588 | 1.37 | 2,273 | 1,783 | 1.27 |
| Q18 | 9,547 | 6,176 | 1.55 | 6,054 | 4,605 | 1.31 |
| Q19 | 56 | 99 | 0.61 | 33 | 81 | 0.47 |
| Q20 | 2,253 | 3,295 | 0.68 | 1,509 | 2,128 | 0.71 |
| Q21 | 3,019 | 2,944 | 1.03 | 1,990 | 1,852 | 1.07 |
| Q22 | 4,700 | 5,259 | 0.89 | 3,200 | 3,097 | 1.03 |
| Q23 | 530 | 1,140 | 0.47 | 370 | 734 | 0.51 |
| Q24 | 142 | 372 | 0.40 | 97 | 227 | 0.45 |
| Q25 | 699 | 1,066 | 0.66 | 422 | 585 | 0.73 |
| Q26 | 144 | 388 | 0.39 | 100 | 231 | 0.46 |
| Q27 | 2,402 | 2,789 | 0.86 | 1,562 | 1,689 | 0.93 |
| Q28 | 21,471 | 38,841 | 0.55 | 11,859 | 20,824 | 0.57 |
| Q29 | 157 | 167 | 0.94 | 95 | 126 | 0.77 |
| Q30 | 1,964 | 1,909 | 1.03 | 1,195 | 1,223 | 0.98 |
| Q31 | 2,367 | 2,179 | 1.09 | 1,572 | 1,353 | 1.16 |
| Q32 | 9,380 | 5,847 | 1.60 | 5,732 | 4,583 | 1.25 |
| Q33 | 8,997 | 6,752 | 1.33 | 5,949 | 4,550 | 1.31 |
| Q34 | 9,207 | 7,026 | 1.31 | 5,890 | 5,052 | 1.17 |
| Q35 | 1,373 | 1,118 | 1.23 | 858 | 818 | 1.05 |
| Q36 | 139 | 139 | 1.00 | 96 | 128 | 0.77 |
| Q37 | 70 | 126 | 0.59 | 59 | 105 | 0.60 |
| Q38 | 72 | 82 | 0.90 | 70 | 82 | 0.86 |
| Q39 | 299 | 249 | 1.19 | 231 | 212 | 1.08 |
| Q40 | 46 | 65 | 0.74 | 31 | 63 | 0.56 |
| Q41 | 37 | 67 | 0.61 | 25 | 62 | 0.49 |
| Q42 | 42 | 72 | 0.63 | 31 | 70 | 0.51 |

</details>

### Older runs

The runs in this section came before CI's, and were made by hand between 2026-12-14 and 2026-12-17: on GCP VMs, on a Mac, and on Cloudflare ([below](#on-cloudflare)). None has been repeated on `main` since, because each needs a VM or a deploy started by hand. `main` has changed since, in the queries it runs and in their speed: the top-k queries Q23, Q24 and Q26, for one, now take under half DuckDB's time on CI, where they took 1.3 to 1.4 times it at `6e309f7` on GCP. So these runs say where WCOL stood on their dates, not where it stands now. The GCP runs' geometric means also leave out Q0 and Q6 and add nothing to the times, unlike CI's.

#### Against DuckDB 2.0.1, on 16 vCPUs

Both engines ran on a GCP `c2d-highcpu-16` VM (AMD EPYC 7B13, 16 vCPUs on 8 cores), each query in its own process, pinned to all 16 vCPUs with 16 threads and an 8 GiB memory budget. Each time is the median of two rounds, each round the fastest of three runs. Only the 33 queries `main` ran then were timed. Every answer from all three WCOL builds matched DuckDB's. The runs are in [docs/results/duckdb-2.0.1-c2d.csv](docs/results/duckdb-2.0.1-c2d.csv).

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

These are the latest runs with a small budget, from 2026-12-15. They are against DuckDB 1.3.2 and have not been repeated with 2.0.1. Both engines ran on a GCP `c4n-standard-48-lssd` VM (Intel Xeon Platinum 8581C, local NVMe), each process pinned to 16 cores, WCOL at `a2a62a3`, one run of each query at each budget. Totals cover the 29 queries both engines finished at every budget, and every answer WCOL gave matched DuckDB's. The runs are in [docs/results/duckdb-comparisons.csv](docs/results/duckdb-comparisons.csv).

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

![Total time on 29 ClickBench queries at 16 cores, by memory budget: WCOL 10.2 s at 2 GiB and about 10 s from 8 GiB up; DuckDB 27.7 s at 2 GiB and about 7.4 s from 8 GiB up](docs/results/memory-budget-sweep.svg)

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

This is not a ClickBench submission, and it covers only part of the benchmark: the 33 queries timed on GCP at `6e309f7`'s code (run as `e6d37c7`) on 2026-12-17, with 16 threads and 8 GiB, [above](#against-duckdb-201-on-16-vcpus). Redoing it needs a GCP run that times all 43. The published results are ClickBench's for the single Parquet file on `c6a.4xlarge` (AMD EPYC, 16 vCPUs, 32 GiB), taken from ClickBench at `d664a895` on 2026-12-17.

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

Every entry's score and rank is in [docs/results/clickbench-published-ranking.csv](docs/results/clickbench-published-ranking.csv), and the scaling, query by query, in [docs/results/clickbench-published-bridge.csv](docs/results/clickbench-published-bridge.csv).

#### Earlier runs, against DuckDB 1.3.2

<details>
<summary>Runs A to C, from 2026-12-14 and 2026-12-15</summary>

These compared WCOL with DuckDB 1.3.2, before the batch hot path landed: it builds, packs and hashes group keys a column at a time instead of a row at a time. They are kept as history; run C is the memory pressure run above. Each engine ran each query in its own process, with the same thread count and memory budget, and every answer WCOL gave matched DuckDB's. The runs are in [docs/results/duckdb-comparisons.csv](docs/results/duckdb-comparisons.csv).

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

From 2 to 16 cores, WCOL's total fell 5.8 times and DuckDB's 6.7 times (run B). On 4 cores, `perf stat` counted 690 instructions per row on Q4 for WCOL against 249 for DuckDB ([docs/results/instructions-per-row.csv](docs/results/instructions-per-row.csv)). The batch hot path that followed, measured against `c1830da` on the Mac, is in [docs/results/batch-hot-path-ab.csv](docs/results/batch-hot-path-ab.csv).

</details>

## ClickBench coverage

All 43 of ClickBench's queries (Q0 to Q42) run on `main`. They are listed in `scripts/clickbench-queries.tsv`, beside some probes of WCOL's own. Their answers are checked against DuckDB's:

- on the 500,000-row sample, on every pull request: as Wasm on Miniflare (`npm run clickbench:local`, on x86-64), and natively on one thread, on four, and on four within a budget small enough to spill, on x86-64 and arm64 ([docs/ci.md](docs/ci.md));
- on full hits, natively, in CI's bench. In run 50466981186, at `d6587cf`, 42 of 43 matched DuckDB's answers, cached in `data/oracle-cache`, on both runners.

`npm run clickbench:browser` checks them on the sample as the browser plans and runs them, in Node; it is not part of CI.

Q17 has `LIMIT` without `ORDER BY`, so any ten groups are a right answer: its rows are checked as ten distinct groups, each with DuckDB's count (`scripts/clickbench-oracle.ts`). That needs DuckDB on the same file, so on full hits, whose DuckDB answers are cached, Q17 goes unchecked.

Expressions a query groups or aggregates by, such as Q35's `ClientIP - 1`, Q42's `DATE_TRUNC('minute', toDateTime(EventTime))` or Q18's `extract(minute FROM toDateTime(EventTime))`, are columns the scan computes ([docs/scan-task.md](docs/scan-task.md)). Q42's minutes print as seconds since the epoch, UTC. `HAVING` that bounds one `COUNT` by integers (Q27's `HAVING COUNT(*) > 100000`) is applied where a reducer holds whole groups, before it ranks them. Other expressions over a group's keys and aggregates, in `SELECT`, `HAVING` or `ORDER BY` (`SUM(x) / COUNT(*)`, `ROUND(AVG(x), 2)`, `HAVING MAX(x) - MIN(x) > 10 OR COUNT(*) < 5`), are computed by the finaliser from each group's final values, before its order and limit, as DuckDB computes them: `/` gives a float, and NULL, division by zero and AND and OR's three-valued logic come out as DuckDB's do. Such a `HAVING` keeps reducers from ranking or cutting groups, since only the finaliser knows which it keeps. `MIN` and `MAX` of a text column compare bytes (Q21, Q22, Q28), and refuse a value past 16 KiB rather than cut it. `REGEXP_REPLACE` (Q28) replaces the first match as DuckDB's RE2 does, with the `regex` crate's engines (`regex-automata`), and refuses `\w`, `\d`, `\s` and `\b`, which RE2 reads as ASCII; a regular expression in `WHERE` runs on the same engines, on each dictionary entry once. `CASE WHEN` (Q39) takes one `WHEN` with a text `THEN` and a text or NULL `ELSE`. The scan computes both as text columns.

Known gaps:

- On Cloudflare, the deployed build is still `f28ebf9` (2026-12-16), from when `main` ran 39 of the queries. 37 of them ran there ([below](#on-cloudflare)). Q9 and Q17 failed: for a JSON answer, the coordinator's finaliser took at most 8 MiB of groups from all the reducers together, and theirs sent more. `main` has since raised that budget to 1 MiB per reducer, and 8 MiB at least (`src/runtime/coordinator/task-errors.ts`), and runs Q21, Q22, Q28 and Q39 as well. None of that has been deployed or run on Cloudflare yet.
- At 2 GiB on 16 cores, `a2a62a3` refused Q24 to Q26 before starting, because their scans' floors exceeded the budget. `fb9ece7` has since cut those floors, but they have not been rerun at 2 GiB on full hits. They run at 8 GiB, and at 12 GiB on CI.

## On Cloudflare

The runs in this section are older than CI's, from 2026-12-14 and 2026-12-16. The build deployed is still `f28ebf9`, from 2026-12-16. `main` has not been deployed since, and none of these runs has been repeated on it.

### Against Athena

ClickBench publishes results for Amazon Athena reading the same single Parquet file. The baseline here is its Athena (single) result of 2026-11-16: per query, the faster of its second and third runs, as ClickBench reports hot times. Athena's times are what its client saw, so WCOL's are too: from `POST /jobs` to the answer, on hosted Workers against full hits in R2. Both WCOL runs used the planner's default choice of reducers. As the warm runs recorded it, 14 queries needed none, 6 used reducer Durable Objects and 17 used containers. The runs are in [docs/results/cloudflare-vs-athena-cold.csv](docs/results/cloudflare-vs-athena-cold.csv) and [docs/results/cloudflare-vs-athena-hot.csv](docs/results/cloudflare-vs-athena-hot.csv).

| WCOL | Date | Queries | WCOL | Athena, hot | WCOL / Athena | Geometric mean | WCOL faster on |
|---|---|--:|--:|--:|--:|--:|--:|
| `f28ebf9` as deployed, cold: the faster of two passes | 2026-12-16 | 37 | 144.3 s | 78.7 s | 1.83 | 1.75 | 3 of 37 |
| `f28ebf9` with a warm pool, hot: the fastest of runs 2 and 3 in either of two passes | 2026-12-16 | 37 | 110.7 s | 78.7 s | 1.41 | 1.31 | 6 of 37 |

As deployed, every job starts fresh Durable Objects and containers, and production stays that way by design. The warm build (`5bd2945`) adds to `f28ebf9` only a pool that keeps node Durable Objects and reducer containers warm between jobs, to time hot runs the way ClickBench does. It was a measurement build and was never on `main`.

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

Above, the planner sends large group states to containers. These runs, on 2026-12-14, show the same queries' reducers on Durable Objects alone, each within its 128 MB isolate, spilling to R2. Each job ran 32 scan Durable Objects, and every answer matched DuckDB's. Times are what the client saw, and every job started fresh objects. The runs are in [docs/results/cloudflare-hosted.csv](docs/results/cloudflare-hosted.csv).

| Query | 128 reducer Durable Objects, two runs | 64 reducer containers (`basic`) |
|---|--:|--:|
| Q13 | 8.9 s, 11.6 s | 5.1 s |
| Q16 | 12.5 s, 21.4 s | 4.1 s |
| Q32 | 23.1 s, 19.7 s | 6.4 s |
| Q33 | 41.1 s, 44.9 s | 6.4 s |

- These are the four queries whose reducers spill on Durable Objects, run at `fc9a2f2`. On Q33, the 128 reducer objects wrote 2.7 GiB of spill to R2 and read it back in about 17,800 reads; on Q32, 0.9 GiB. The reducers' last phase, where they read their spill back and rebuild each partition, took most of the time: on Q33 the scans were done 9.6 s and 10.3 s into the job, and the reducers finished at 39.2 s and 43.3 s. In that build each reducer waited on one spill read at a time.
- The node Wasm, which runs scans and reducers, has no planner. In the build deployed for these runs it was 1,004,434 bytes, 392,298 gzipped.

## How it works

```text
POST /jobs ─► coordinator ─► reads the Parquet footer, plans the SQL into a graph of tasks
                  │
                  ├─► scans       read Parquet by byte range, filter, partially aggregate
                  │      │ hash-partitioned streams of partial groups
                  ├─► reducers    merge groups; spill hash partitions when memory runs out
                  │      │
                  └─► finaliser   sort, limit, format the answer
```

On Cloudflare, the coordinator is one Durable Object per job, scans and reducers are Durable Objects (or containers, for large reducers), and R2 holds the source and the spill. Natively, the same graph runs in one process: tasks on a pool of worker threads, or on one thread in order; reads and spill on I/O threads; spill in local files. In the browser, a query is planned as one scan beside its root, and runs in one Web Worker with nothing spilled.

- The planner (`wcol-plan`) answers some queries from the footer alone, such as `COUNT(*)`. Otherwise it plans scans, and one of five shapes after them: a gather, where one root merges what the scans send; a hash plan, where scans partition partial groups by key hash across a power-of-two number of reducers chosen from its estimate of the group state; rows, which one root sorts and limits; and two kinds of Parquet export ([architecture](docs/architecture.md)).
- Every task is one `StreamPoolSession` (`wcol-exec`) running a compiled program: a scan, a reducer or the finaliser. The host feeds it bytes and moves its output; the session owns its step loop, buffers, end of input and errors. One TypeScript runner (`src/runtime/coordinator/run-graph.ts`) runs every graph on Cloudflare, in the browser and in the tests, through one adapter per host. The native host (`run_native`, in `rust/wcol`) drives the same sessions, and a container reducer is the native host running one reducer task.
- Scans use a Sans-I/O Parquet scanner (`wcol-parquet`). Dictionary-encoded strings stay as dictionary ids for as long as possible. Scans claim row groups at run time, heaviest first, so the last units handed out are the lightest. A top-k over rows reads its row groups best first, by their footer statistics, and passes over those that hold no row it would keep.
- Edges are streams of WCS frames, pulled per edge with at most one pending read and one ready chunk per port. A slow consumer slows the reads behind it.
- On the native host, memory has three terms: a floor per task, reserved before anything opens; grants past it, which may be refused; and the budget, which floors and grants never exceed. A counted run, which counts every allocation, checks that no task's heap went past its floor and grants. On a Durable Object, a reducer has a 16 MiB target by default: a quarter for its group table, the rest for spilled partitions kept in memory.
- Spill is partitioned, not sorted. A spill splits the table's groups 16 ways by a digit of their hash. When the inputs end, each partition is rebuilt in the emptied table in turn, and a partition too large for the table splits 16 ways again.
- On Cloudflare, a job runs as numbered attempts. Every task and edge carries its attempt, a node refuses work from an attempt that is not current, and publishing the result is a separate step that can be retried. Every failure carries a class: WCOL refused the job, its input was bad, infrastructure failed (retryable), or an invariant broke (a bug). Only a retryable failure runs again: the coordinator reads the persisted graph and starts a new attempt through the same runner, up to three attempts in all. Any other failure, such as an answer too large for JSON, fails the job at once, as does a stall.

More depth: [architecture](docs/architecture.md), [the native host](docs/native-host.md), [partitioned spill](rust/wcol-aggregate/docs/partitioned-spill.md), [the job API](docs/job-api.md), [deploying](docs/deploy.md), [CI](docs/ci.md), [the CI speed gate](docs/speed-gate.md), and [illustrated explainers](https://davidgtonge.github.io/wcol/). Contributors, human or AI, should read [AGENTS.md](AGENTS.md), which sets out how the code is meant to be structured.

## Getting started

### Build and test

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

### Run a query natively

The repository includes a 500,000-row sample of the hits table, `data/hits_subset_500k.parquet`.

```bash
cd rust
cargo run --release -p wcol --features native --bin native_run -- \
  ../data/hits_subset_500k.parquet \
  'SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10' \
  --memory 1073741824
```

The answer prints as JSON, and then the time goes to stderr: from opening the file, through reading its footer, to the answer written. `--threads` sets the workers (one a core by default; `0` runs on one thread), and `--memory` the budget in bytes (three quarters of the machine's physical memory by default). A plan whose floors exceed the budget is refused before it starts. Add `--features native,gzip` to read gzip pages. ClickBench's entry, `clickbench/wcol`, runs it a process a query with these defaults.

### Run a query in a web page

`npm run build:browser` builds a demo page into `dist/browser`, after `npm run build:wasm`. Drop a Parquet file on it or give its URL, and it plans and runs SQL in a Web Worker with the same planner, runner and Wasm, within a memory budget it does not spill past. `npm run serve:browser` serves it at http://localhost:8790/, with `data/` at `/data/`.

### ClickBench on your machine

- `npm run bench:native` runs every ClickBench query natively on the sample, on one thread, checks each answer against DuckDB, and times both. Pass another file after `--`.
- `npm run build:wasm`, then `npm run clickbench:local`, runs the same queries through the Workers code on Miniflare against the sample, checked against DuckDB. `npm run clickbench:browser` runs them as the browser does, in Node.
- `scripts/native-vs-duckdb.ts` times WCOL against the DuckDB CLI on a file, each query in its own process. CI's bench runs `RUNS=5 THREADS=4 BUDGET_GIB=12 KILL_GIB=13 MIN_FREE_GIB=5 npx tsx scripts/native-vs-duckdb.ts hits.parquet`; run A (under [Earlier runs](#earlier-runs-against-duckdb-132)) used `BUDGET_GIB=2 THREADS=4`. It needs the DuckDB CLI and the full file (`https://datasets.clickhouse.com/hits_compatible/hits.parquet`). It checks answers against cached DuckDB answers in `data/oracle-cache`, which `scripts/oracle-on-host.sh` computes on a larger machine, and by default stops either engine past 6 GiB resident (`KILL_GIB`).
- `npm run gate:speed` runs CI's speed gate on Node 22.18 or later: 13 queries on the sample, and two within a 32 MiB budget, whose counts of work it compares with `scripts/speed-gate-baseline.json` ([docs/speed-gate.md](docs/speed-gate.md)).

### Deploy to Cloudflare

You need a Cloudflare account with Workers Paid (Durable Objects with SQLite storage, and Containers), an R2 bucket, and Docker running with its buildx plugin. [docs/deploy.md](docs/deploy.md) has the steps and the limits. In short:

1. Set `bucket_name` under `[[r2_buckets]]` in `cloudflare/wrangler.toml` and `cloudflare/wrangler.node.toml`, and upload your Parquet file to it.
2. `npm run build:wasm`. Deploy bundles the Workers and builds the reducer's container binary itself, but takes the Wasm as built.
3. `npx wrangler login`, then `npm run deploy`, which deploys the node Worker, then the coordinator Worker, and waits for the rollout.
4. `npx wrangler secret put WCOL_API_TOKEN --config cloudflare/wrangler.toml`. `/jobs` requires `Authorization: Bearer <token>`, and refuses every job until the secret is set: one request can start hundreds of Durable Objects and containers on your account.

The coordinator's URL serves a console at `/`, which shows a job's graph as it runs, with its bytes and cost. Without a token, the console replays recorded runs of some ClickBench queries instead of starting jobs; `scripts/record-console-runs.ts` records them into `cloudflare/console/recordings/`, and the next deploy serves them. A job is a single request. `"bucket": "output"` names the Workers' R2 binding, not the bucket itself:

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

## Limits

- WCOL is a research project, not a product.
- A query reads one table: joins and window functions are not supported.
- `WHERE` takes comparisons, `LIKE`, `ILIKE`, `GLOB`, `IN`, `IS NULL` and regular expressions (`regexp_matches`, `regexp_full_match`, `~`, `SIMILAR TO`), `NOT` of each, joined by `AND` and `OR`. It does not take `LIKE ... ESCAPE`, a `GLOB` with `?`, `[` or `\`, or a regular expression with `\d`, `\w`, `\s`, `\b` or `\p`.
- Parquet's logical types, such as dates, timestamps and decimals, are not read yet: a column is its physical type, so a date is its number of days, and a `'YYYY-MM-DD'` literal compared with a number column is read as one.
- Default builds decode uncompressed and Snappy pages, and native builds (`wcol`'s `native` feature) ZSTD pages too; the reducer server does not scan, and leaves ZSTD off. Gzip pages need the `gzip` feature: `npm run build:node-wasm:gzip` for the node Wasm, or `--features gzip` for the native binaries. `npm run build:node-wasm:zstd` builds the node Wasm with ZSTD, and `node scripts/build-split-wasm.mjs node gzip,zstd` with both; the default node Wasm is Snappy-only, which keeps it inside its size budget. The Common Crawl URL index uses gzip through CC-MAIN-2025-33 and ZSTD from CC-MAIN-2026-30.
- ZSTD is libzstd, C that the `cc` crate compiles, so a build with it needs a C compiler for its target: natively the system's; for the Wasm a clang with the WebAssembly backend, which Apple's lacks (on macOS `brew install llvm`, which the build script then uses; on Ubuntu `apt-get install clang llvm`; elsewhere set `CC_wasm32_unknown_unknown` and `AR_wasm32_unknown_unknown` to a clang and its llvm-ar).
- The browser does not spill, and answers JSON only.

## Repository layout

```text
rust/
  wcol-data/             batches, column views, dictionaries, the catalog, the WCS wire
  wcol-predicate/        predicate compile and filter kernels
  wcol-parquet/          the Sans-I/O Parquet scanner, the footer plan, the Parquet writer
  wcol-aggregate/        the group table, aggregates and sketches, the combiner, spill
  wcol-exec/             the stream pool and its tasks (scan, reduce, finalise), their kernels
  wcol-plan/             SQL parser, logical and physical planner, job planning
  wcol/                  the native host (run_native), native_run, native_bench, end-to-end tests
  wcol-node-wasm/        Wasm for scan and reducer Durable Objects (no planner)
  wcol-coordinator-wasm/ Wasm for the coordinator: planning and the finaliser
  wcol-reducer-server/   the container reducer: the native host running one reducer, over HTTP
src/runtime/             TypeScript host: feeds the Wasm bytes and streams, runs the task graph
src/browser/             WCOL in a web page: the query worker and the demo page
cloudflare/              the Workers, the Durable Objects, the container class, the console
tests/                   TypeScript tests, run against the release Wasm
scripts/                 build, deploy, ClickBench and benchmark scripts
docs/                    design notes; docs/results holds the data behind the tables above
```

Parquet's Thrift metadata and page decoding come from [`compact-parquet-thrift`](https://crates.io/crates/compact-parquet-thrift) ([source](https://github.com/davidgtonge/compact-parquet-thrift), [explainer](https://davidgtonge.github.io/compact-parquet-thrift/)).

## License

The code is MIT. See [LICENSE](LICENSE).

The MIT licence does not cover the data. `data/hits_subset_500k.parquet` (a 500,000-row sample of the hits table) and the expected answers under `tests/fixtures/golden/` come from the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset, which ClickHouse publishes from anonymised Yandex.Metrica web analytics. They are included here only for testing, under the terms the dataset is published with.
