# Not asking for huge pages, rather than turning them off

> **Rejected** (kept [PR #524](https://github.com/davidgtonge/wcol/pull/524)'s rule) · [PR #622](https://github.com/davidgtonge/wcol/pull/622), with the code as patches · earlier: [PR #547](https://github.com/davidgtonge/wcol/pull/547)

## Hypothesis

Since [PR #524](https://github.com/davidgtonge/wcol/pull/524) a process turns huge pages off (`prctl`) on a machine whose page faults [scan in vain for them](huge-pages-and-failing-compaction.md). That spares Q18 and Q32 their stalls, but it also gives up huge pages the kernel had free, and every query then pays for its small pages.

Only memory that *asked* (`MADV_HUGEPAGE`) stalls, under the kernel's default `defrag`. So where the kernel gives huge pages to any memory (THP `always`), telling mimalloc not to ask should keep the free ones and lose only the stalls. One doubt: mimalloc has asked for its first GiB before `main` runs, which is all a small query ever uses.

## What was tried & results

A prototype held four settings in one binary:

- *ask*: huge pages as they were before the rule.
- *off*: the rule as it is.
- *later*: mimalloc's `mi_option_allow_thp` set to 0 once the binary has read its arguments, where the rule is applied today.
- *early*: the same from a constructor, before the first GiB is mapped.

All of it ran on the bench box: a 6-core Ryzen 5 3600 that other work shares, 56 days up, THP `always`, `defrag` `madvise`, twelve threads, 24 GiB budget, full hits. The rule fires there. Times are the whole process, exit included. Ratios are geometric means over the queries of each one's median ratio within a round, with the range that holds 90% of resampled rounds. "Free" is memory free in blocks the size of a huge page.

- **What each asks for.** Read from `/proc/PID/smaps` while Q18 ran:

  | | Asked for | Resident | In huge pages |
  |---|--:|--:|--:|
  | *ask* | all of it | 6.6 GiB | 4.3 GiB |
  | *off* | all of it, refused | 6.3 GiB | none |
  | *later* | the first GiB | 6.9 GiB | 4.5 GiB |
  | *early* | none of it | 6.7 GiB | 4.1 GiB |

- **The four settings, on good hours and bad.** Big is Q4, Q8, Q13, Q16, Q33, Q18 and Q32, and in the worse hour Q4, Q16, Q18 and Q32. Small is Q7, Q19, Q20 and Q37.

  | | Free, median | Load | Rounds | *off* ÷ *ask* | *later* ÷ *off* | *early* ÷ *off* |
  |---|--:|--:|--:|--:|--:|--:|
  | Big, good hour | 3.9 GiB | 8 to 46 | 6 | 0.99 (0.97 to 1.04) | 0.90 (0.87 to 0.92) | 0.90 (0.88 to 0.92) |
  | Small, good hour | 1.7 GiB | 38 to 44 | 25 | 1.13 (1.09 to 1.18) | 0.88 (0.84 to 0.91) | 0.88 (0.84 to 0.92) |
  | Big, worse hour | 675 MiB | 35 to 61 | 12 | not run | not run | 0.98 (0.95 to 1.00) |
  | Small, bad hour | 58 MiB | 89 to 106 | 7 | 0.43 (0.30 to 0.53) | **2.33 (1.80 to 3.10)** | 0.90 (0.85 to 1.05) |

  *ask* was not run in the third row's hour, so nothing shows how much there was to stall for; kernel CPU was level between the two that were. One round of all four settings on the big queries at load 69 to 93 was too noisy to use.
- **What the rule costs on a good hour.** The first row hides it, since Q18 and Q32 stalled even then and took 0.74 (0.70 to 0.78) of the time for going without. The other five took 1.12 (1.09 to 1.18), and the small ones 1.13, Q19 the most at 1.20. Q19 took 22,600 page faults against 860. The rule's own runs had shown no cost at twelve threads: they had three rounds, and no query under 0.6 s.
- **Why the obvious fix backfires.** On the good hours *early* against *later* was 0.99 (0.97 to 1.01) and 1.00 (0.97 to 1.02), so the first GiB seemed not to matter, and *later* was written up as a finished change. The bad hour showed the fault. By the time a binary can say anything mimalloc has asked for its first arena, 1 GiB, and `MADV_HUGEPAGE` cannot be taken back to neutral. A small query never leaves that arena, so with no huge page free it stalls just as before the rule. Median milliseconds, bad hour:

  | | *ask* | *off* | *later* | *early* |
  |---|--:|--:|--:|--:|
  | Q7 | 809 | 144 | 602 | 148 |
  | Q19 | 720 | 237 | 789 | 210 |
  | Q20 | 4,640 | 4,148 | 4,477 | 4,106 |
  | Q37 | 295 | 175 | 530 | 195 |

  The finished change, as a release build against main on the same four in another bad hour (22 MiB free, load 73 to 88, five or six rounds), took 2.91 times as long (2.14 to 3.17).
- **What *early* needs.** A function in `.init_array.00102`, right after mimalloc's own constructor at 101, in each binary. It reads `/proc/vmstat` without allocating, starts mimalloc and sets option 43, which `libmimalloc-sys` does not name. It was written, linted and unit-tested, but not timed.
- **A tight limit.** In a unit limited to 5 GiB with no swap, whose budget is 4 GiB, the least at which any of this applies, Q18, Q32 and Q33 ran three times each in *ask*, *off* and *later*. All 27 finished with the same answers. Nothing read the unit while they ran. *early* was not run there.

Every figure but the release build's comes from the prototype, which took its setting from the environment. So its *later* and *early* leave out the read of `/proc/vmstat` that *off* makes (60 µs) and that either would need.

## Decision

Rejected. *later* loses far more on a bad hour than it wins on a good one, and the bad hours are what the rule is for. *early* measured well, about 10% faster with huge pages free and no loss without, but:

- **It would break silently, and into the worst case.** It works only while mimalloc's constructor runs at 101, option 43 is `allow_thp` and `mi_process_init` may be called early. If an update moved the first, the function would run at the wrong time, nothing would fail, and small queries could stall as *later* does. A test can check the option's number but not the order, and CI cannot see it, since the rule does not fire on its runners.
- **It would make two answers to one question.** The Python and Node.js packages have no `main` of ours, so it would not reach them. Today one function decides, where the budget is known.
- **Few machines would gain:** those where the rule fires and THP is `always`. Where the kernel gives huge pages only to memory that asks (THP `madvise`, as on CI's runners), not asking should be going without, much as today. No such machine where the rule fires has been tested.

So the rule stays, and on a machine where it fires it costs the queries that do not stall about an eighth on a good hour.

Worth another look if mimalloc can be told at build time, or before its first arena without a constructor; or if the rule is seen to fire on a common kind of machine, such as a cloud VM with THP `always`.
