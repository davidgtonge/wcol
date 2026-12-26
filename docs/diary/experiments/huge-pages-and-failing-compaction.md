# Huge pages on a machine that scans in vain for them

> **Adopted** · [PR #524](https://github.com/davidgtonge/wcol/pull/524) · earlier: [PR #86](https://github.com/davidgtonge/wcol/pull/86), [PR #106](https://github.com/davidgtonge/wcol/pull/106) (closed)

## Hypothesis

On the bench box, doubling the cores (6 threads on 3 cores to 12 on 6) made group-bys only 1.14 to 1.47 times as fast, where scans gained 1.68 to 1.75. Q18 on twelve threads spent more CPU in the kernel (31.5 s) than in the engine (28.5 s). [PR #106](https://github.com/davidgtonge/wcol/pull/106) had blamed huge pages for stalls on this box and turned them off at every budget, and an AWS run refuted that: on a fresh machine they were worth 10 to 19%.

The expectation here: the kernel time is the hunt for huge pages failing on this machine in particular, and a process can tell such a machine from a fresh one when it starts.

## What was tried & results

On full hits. The bench box is a 6-core Ryzen 5 3600 that other work shares, 56 days up, THP `always` and `defrag` `madvise`. It was at load 30 to 70 from other jobs for the first runs, so their proportions hold better than their seconds.

Two times are given for the bench box. The *printed* time is what `wcol` reports, up to its answer. The *whole process* runs to its exit, which takes longer without huge pages: the kernel frees the memory by the small page. [PR #524](https://github.com/davidgtonge/wcol/pull/524) was argued from printed times alone, which flattered it.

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
- **A first rule: failed tries ([PR #524](https://github.com/davidgtonge/wcol/pull/524)'s first commit).** A binary that keeps huge pages by its budget read `/proc/vmstat` once at start (60 µs) and gave them up where failed tries outnumbered successes eight to one, over a thousand at least. Main against the branch on the box, twelve threads, three interleaved rounds, medians, with about 3 GiB free in huge-page-sized blocks:

  | | Printed, main → branch | Whole process, main → branch | Kernel CPU, main → branch |
  |---|--:|--:|--:|
  | Q18 | 12.44 → 8.88 s (0.71) | 12.96 → 9.41 s (0.73) | 26.0 → 6.2 s |
  | Q32 | 11.60 → 8.87 s (0.76) | 12.13 → 9.64 s (0.79) | 23.9 → 5.9 s |
  | Q13 | 2.70 → 2.13 s (0.79) | 2.80 → 2.38 s (0.85) | 1.1 → 2.1 s |
  | Q16 | 3.04 → 2.65 s (0.87) | 3.10 → 2.94 s (0.95) | 1.5 → 2.5 s |
  | Q4 | 1.33 → 1.19 s (0.90) | 1.35 → 1.35 s (1.00) | 0.7 → 1.2 s |
  | Q33 | 6.97 → 6.47 s (0.93) | 7.00 → 6.77 s (0.97) | 1.6 → 2.1 s |
  | Q20 | 2.27 → 2.26 s (1.00) | 2.28 → 2.29 s (1.01) | 0.7 → 0.7 s |
  | Q8 | 1.27 → 1.39 s (1.10) | 1.29 → 1.56 s (1.21) | 0.8 → 1.2 s |
  | Geometric mean | 0.87 | 0.93 | |

  With almost none free, a single Q18 run took 17.7 s on main and 4.2 s on the branch, as printed.
- **CI's bench refuted that signal.** Its runners are fresh virtual machines with 16 GB, and the rule fired on them part-way through a run. The branch over main's runs of the same day on the same CPU (4 threads, 12 GiB, fastest of 5; main's runs agree within 1 to 5%):

  | | x86-64, EPYC 9V74 | arm64, Neoverse-N2 |
  |---|--:|--:|
  | Q4 to Q13 | 1.00 to 1.02 | 0.99 to 1.03 |
  | Q16 | 1.15 | 1.26 |
  | Q18 | 1.20 | 1.26 |
  | Q32 | 1.24 | 1.40 |
  | All 43, geometric mean | 1.03 | 1.06 |
- **What a fresh runner's counts look like.** A lab branch ran main's bench with a line of `/proc/vmstat` every five seconds. Early in the run eight to twenty-five tries failed for each that succeeded, so the first rule fired from about Q13. But each try scanned a few hundred pages, the kernel dropped file cache (about 1 GiB a large query), and 96 in 100 huge-page faults were served. Each candidate signal, since boot:

  | | Bench box | CI runners, highest in a run |
  |---|--:|--:|
  | Failed tries a success | 35 | 9 to 25 |
  | Pages scanned in faults a try | 35,000 | 2,600 |
  | Huge-page faults that went without, per one served | 1.19 | 0.05 |
  | Pages scanned in faults a huge page made | 1,270,000 | 10,200 |

  The last separates them best and is the cost of what stalling buys. The third row's 1.19 counts every process on the box over 56 days, most of which never asked and so never stalled.
- **The rule now.** Huge pages go where faults have scanned more than 131,072 pages (512 MiB) for each huge page they made, counting at least 128 made. That is about ten times from either machine.
- **A calmer box run** (load 3 to 12, 4 to 6 GiB free in huge-page-sized blocks, three rounds, twelve threads). Medians, huge pages on → off:

  | | Printed | Whole process | Exit after the printed time |
  |---|--:|--:|--:|
  | Q18 | 4.26 → 3.69 s (0.87) | 4.39 → 4.21 s (0.96) | 0.13 → 0.59 s |
  | Q32 | 3.92 → 3.34 s (0.85) | 4.05 → 3.72 s (0.92) | 0.12 → 0.40 s |
  | Q4 | 0.62 → 0.58 s (0.94) | 0.63 → 0.70 s (1.11) | 0.01 → 0.13 s |
  | Q8 | 0.80 → 0.71 s (0.88) | 0.82 → 0.84 s (1.03) | 0.01 → 0.14 s |
  | Q13 | 1.14 → 1.17 s (1.02) | 1.16 → 1.27 s (1.09) | 0.02 → 0.18 s |
  | Q16 | 1.90 → 1.88 s (0.99) | 1.92 → 2.10 s (1.09) | 0.02 → 0.22 s |
  | Q33 | 2.37 → 2.28 s (0.96) | 2.39 → 2.47 s (1.03) | 0.02 → 0.19 s |
  | Q20 (scan) | 0.63 → 0.63 s (1.00) | 0.63 → 0.64 s (1.01) | 0.01 → 0.02 s |
  | Q21 (scan) | 0.96 → 0.87 s (0.91) | 0.97 → 0.96 s (0.99) | 0.01 → 0.08 s |
  | Geometric mean | 0.93 | 1.03 | |

  Q18 and Q32 stalled a little even then, their kernel CPU 10 to 11 s against 6 s for a few hundred faults that went without. The rest were handed their huge pages without a stall, which cut their TLB misses from 3 to 28 million to 2 million at most. By the whole process the geometric mean was 1.06 at 6 threads on 3 cores and 1.13 at 6 threads on 6. So on this bare-metal machine free huge pages are worth a few per cent, most of it at exit, where on CI's virtual machines they are worth 15 to 40% on the largest group-bys.
- **The stalls were not the scaling gap.** The same run with huge pages off, so nothing stalls, from 6 threads on 3 cores to 12 on 6. The fastest of three runs each, since other jobs took CPUs from some:

  | | Speed-up | CPUs used | Engine CPU | Cycles an instruction |
  |---|--:|--:|--:|--:|
  | Q32 | 1.35 | 100 → 86% | 22.1 → 28.2 s | 1.03 → 1.29 |
  | Q16 | 1.36 | 99 → 87% | 9.7 → 12.4 s | 0.88 → 1.12 |
  | Q18 | 1.36 | 100 → 90% | 24.6 → 32.7 s | 0.96 → 1.27 |
  | Q13 | 1.42 | 94 → 86% | 6.9 → 8.7 s | 0.78 → 0.99 |
  | Q4 | 1.50 | 99 → 93% | 3.7 → 4.5 s | 0.91 → 1.13 |
  | Q33 | 1.51 | 99 → 90% | 18.2 → 21.7 s | 0.71 → 0.84 |
  | Q8 | 1.62 | 97 → 96% | 4.8 → 5.9 s | 0.84 → 1.00 |
  | Q20 (scan) | 1.66 | 97 → 86% | 5.1 → 5.2 s | 0.52 → 0.53 |
  | Q21 (scan) | 1.78 | 95 → 91% | 7.1 → 7.3 s | 0.50 → 0.51 |

  What sets the group-bys apart is cycles an instruction, which grow 19 to 32% with the second three cores, the scans' 1 to 2%. Instructions stay within 1% and the clock at 4.0 GHz, so the extra cycles look like waiting for memory. The box's cores share cache in two threes, so that may be traffic between the two or memory itself: not separated yet. (The counters took turns on the CPU's few slots, so they are estimates.) Workers short of tasks are not the cause: sampled by `/proc/PID/task/*/schedstat` while other jobs held most CPUs, Q16's twelve workers wanted 10 to 12 CPUs nearly throughout.
- **Signals considered and left.**
  - *Free huge-page-sized blocks (`/proc/buddyinfo`).* It changes by the minute, and a fresh machine whose page cache is full has few free as well, yet makes huge pages cheaply ([PR #106](https://github.com/davidgtonge/wcol/pull/106)'s AWS run: compaction cost 0.3 to 0.6 s a query there).
  - *Watching kernel against engine CPU while the query runs.* It measures the cost itself, but the kernel splits a thread's time by sampling at its tick, so it needs windows of 100 ms or more and does nothing for a short query. It also puts a feedback loop in the worker.
  - *Telling mimalloc not to ask, rather than turning huge pages off.* On a THP `always` kernel that keeps the huge pages handed out unasked, which never stall. But mimalloc has asked for its first GiB before `main` runs, and that would have to be un-asked.

## Decision

Adopted in [PR #524](https://github.com/davidgtonge/wcol/pull/524): a process gives up huge pages at start where faults have scanned more than 131,072 pages for each huge page made. On a machine that far gone it trades a few per cent on a good hour, most of it at exit, for Q18 not taking about twice as long on a bad one. Its threshold rests on two machines, and it has not run on a large fresh machine.
