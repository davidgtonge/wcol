# Huge pages on a machine that cannot make them

> **Open** (draft, awaiting review) · [PR #524](https://github.com/davidgtonge/wcol/pull/524) · earlier: [PR #86](https://github.com/davidgtonge/wcol/pull/86), [PR #106](https://github.com/davidgtonge/wcol/pull/106) (closed)

## Hypothesis

On the bench box, doubling the cores (6 threads on 3 cores to 12 on 6) made group-bys only 1.14 to 1.47 times as fast, where scans gained 1.68 to 1.75. Q18 on twelve threads spent more CPU in the kernel (31.5 s) than in the engine (28.5 s). [PR #106](https://github.com/davidgtonge/wcol/pull/106) had blamed huge pages for stalls on this box and turned them off at every budget, and an AWS run refuted that: on a fresh machine they were worth 10 to 19%.

The expectation here: the kernel time is the hunt for huge pages failing on this machine in particular, and a process can tell such a machine from a fresh one when it starts.

## What was tried & results

All on full hits, a 6-core Ryzen 5 3600 that other work shares, 55 days up, THP `always` and `defrag` `madvise`. It was at load 30 to 70 from other jobs for most of these runs, so the proportions hold better than the seconds.

- **Where the kernel time goes.** The box has no `perf`, so a script sampled the process through `perf_event_open` and named the kernel's call chains from `/proc/kallsyms`. Q18, twelve threads, 24 GiB budget, one run each:

  | | Huge pages as on main | Huge pages off |
  |---|--:|--:|
  | Kernel CPU | 43 s | 7 s |
  | Engine CPU | 24 s | 25 s |
  | Kernel time entered by a page fault | 91% | 46% |
  | Kernel time compacting | 65% | none |
  | Tries at making a huge page on the machine meanwhile, failed | 12,082 of 12,388 | 14 of 14 |
  | Huge pages held, of 6.3 GiB | 0.5 GiB | none |

  mimalloc asks for huge pages (`MADV_HUGEPAGE`), and under `defrag` `madvise` a fault in memory that asked stops to make one when none is free.
- **The box's record.** Since boot it had failed 7.58 million of 7.79 million tries (`compact_fail`, `compact_success`). Memory free in blocks the size of a huge page swung between 10 MiB and 3 GiB within minutes, while 20 GiB was free.
- **A quiet run earlier the same day fits.** Q4 and Q8, holding under 2 GiB, had a few thousand page faults and kernel CPU at 0.1 to 0.2 of the engine's: they were given huge pages. Q18 and Q32, at over 6 GiB, had 1.3 million faults and kernel CPU above the engine's. Short queries stalled too: Q19 on twelve threads had 0.4 s in the kernel against 0.1 s in the engine.
- **The rule ([PR #524](https://github.com/davidgtonge/wcol/pull/524)).** A binary that keeps huge pages by its budget reads `/proc/vmstat` once at start (60 µs) and gives them up where failures outnumber successes eight to one, over a thousand at least. Main against the branch, twelve threads, three interleaved rounds, medians, with about 3 GiB free in huge-page-sized blocks:

  | | main | branch | kernel CPU, main → branch |
  |---|--:|--:|--:|
  | Q18 | 12.4 s | 8.9 s | 26.0 → 6.2 s |
  | Q32 | 11.6 s | 8.9 s | 23.9 → 5.9 s |
  | Q13 | 2.7 s | 2.1 s | 1.1 → 2.1 s |
  | Q16 | 3.0 s | 2.7 s | 1.5 → 2.5 s |
  | Q4 | 1.33 s | 1.19 s | 0.7 → 1.2 s |
  | Q33 | 7.0 s | 6.5 s | 1.6 → 2.1 s |
  | Q20 | 2.27 s | 2.26 s | 0.7 → 0.7 s |
  | Q8 | 1.27 s | 1.39 s | 0.8 → 1.2 s |

  With almost none free, a single Q18 run took 17.7 s on main and 4.2 s on the branch.
- **Signals considered and left.**
  - *Free huge-page-sized blocks (`/proc/buddyinfo`).* It changes by the minute, and a fresh machine whose page cache is full has few free as well, yet makes huge pages cheaply ([PR #106](https://github.com/davidgtonge/wcol/pull/106)'s AWS run: compaction cost 0.3 to 0.6 s a query there).
  - *Watching kernel against engine CPU while the query runs.* It measures the cost itself, but the kernel splits a thread's time by sampling at its tick, so it needs windows of 100 ms or more and does nothing for a short query. It also puts a feedback loop in the worker.
  - *Telling mimalloc not to ask, rather than turning huge pages off.* On a THP `always` kernel that keeps the huge pages handed out unasked, which never stall. But mimalloc has asked for its first GiB before `main` runs, and that would have to be un-asked.

## Decision

Open. The rule is in [PR #524](https://github.com/davidgtonge/wcol/pull/524), not yet timed on a quiet box or run on a fresh machine.
