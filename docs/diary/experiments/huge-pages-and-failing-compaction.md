# Huge pages on a machine that scans in vain for them

> **Open** (draft, awaiting review) · [PR #524](https://github.com/davidgtonge/wcol/pull/524) · earlier: [PR #86](https://github.com/davidgtonge/wcol/pull/86), [PR #106](https://github.com/davidgtonge/wcol/pull/106) (closed)

## Hypothesis

On the bench box, doubling the cores (6 threads on 3 cores to 12 on 6) made group-bys only 1.14 to 1.47 times as fast, where scans gained 1.68 to 1.75. Q18 on twelve threads spent more CPU in the kernel (31.5 s) than in the engine (28.5 s). [PR #106](https://github.com/davidgtonge/wcol/pull/106) had blamed huge pages for stalls on this box and turned them off at every budget, and an AWS run refuted that: on a fresh machine they were worth 10 to 19%.

The expectation here: the kernel time is the hunt for huge pages failing on this machine in particular, and a process can tell such a machine from a fresh one when it starts.

## What was tried & results

On full hits. The bench box is a 6-core Ryzen 5 3600 that other work shares, 56 days up, THP `always` and `defrag` `madvise`. It was at load 30 to 70 from other jobs for the first runs, so their proportions hold better than their seconds.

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

  The last separates them best and is the cost of what stalling buys. The second row's 1.19 counts every process on the box over 56 days, most of which never asked and so never stalled.
- **The rule now.** Huge pages go where faults have scanned more than 131,072 pages (512 MiB) for each huge page they made, counting at least 128 made. That is about ten times from either machine.
- **A calmer box run** (load 3 to 12, 4 to 6 GiB free in huge-page-sized blocks, three rounds, twelve threads). Q18 and Q32 took 13 and 15% less time with huge pages off, their kernel CPU 10 to 11 s against 6 s for a few hundred faults that went without. Q4, Q8, Q13, Q16, Q20, Q21 and Q33 were handed their huge pages without a stall, which cut their TLB misses from 3 to 28 million to 2 million at most, and took 0.88 to 1.02 of the time without them. So on this bare-metal machine huge pages are worth little even when free, where on CI's virtual machines they are worth 15 to 40% on the largest group-bys.
- **The stalls were not the scaling gap.** The same run with huge pages off, so nothing stalls, from 6 threads on 3 cores to 12 on 6:

  | | Speed-up | Engine CPU |
  |---|--:|--:|
  | Q16 | 1.17 | 10.4 → 11.2 s |
  | Q13 | 1.29 | 7.2 → 8.7 s |
  | Q32 | 1.38 | 22.4 → 28.1 s |
  | Q18 | 1.42 | 25.4 → 32.7 s |
  | Q33 | 1.50 | 18.3 → 21.7 s |
  | Q20 (scan) | 1.69 | 5.0 → 5.2 s |
  | Q21 (scan) | 1.67 | 7.1 → 7.3 s |

  The group-bys' CPU per row grows 8 to 29% with the second three cores, the scans' 3 to 4%. And Q16 used 60% of its twelve CPUs over the run, where the other queries used 76 to 89%. Neither is explained yet.
- **Signals considered and left.**
  - *Free huge-page-sized blocks (`/proc/buddyinfo`).* It changes by the minute, and a fresh machine whose page cache is full has few free as well, yet makes huge pages cheaply ([PR #106](https://github.com/davidgtonge/wcol/pull/106)'s AWS run: compaction cost 0.3 to 0.6 s a query there).
  - *Watching kernel against engine CPU while the query runs.* It measures the cost itself, but the kernel splits a thread's time by sampling at its tick, so it needs windows of 100 ms or more and does nothing for a short query. It also puts a feedback loop in the worker.
  - *Telling mimalloc not to ask, rather than turning huge pages off.* On a THP `always` kernel that keeps the huge pages handed out unasked, which never stall. But mimalloc has asked for its first GiB before `main` runs, and that would have to be un-asked.

## Decision

Open. The rule in [PR #524](https://github.com/davidgtonge/wcol/pull/524) now reads pages scanned for each huge page made. Its threshold rests on two machines, and it has not run on a large fresh machine.
