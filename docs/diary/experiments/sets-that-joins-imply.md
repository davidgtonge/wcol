# Sets that joins imply: which to try, and how to hold them

> **Partial** · adopted: [#862](https://github.com/davidgtonge/wcol/pull/862), [#907](https://github.com/davidgtonge/wcol/pull/907), [#908](https://github.com/davidgtonge/wcol/pull/908), [#909](https://github.com/davidgtonge/wcol/pull/909) and sets for an EXISTS · adopted since: a list that holds its numbers as bits · not adopted: bits sent from the step to the scan, a stricter rule

## Hypothesis

A filtered small table implies which of the big one's keys can match (`sql_parser/implied.rs`). Finding those keys first, as a step, and dropping every other row in the scan should beat sending the rows to a join or a grouping. The questions were when that pays, and whether a list of up to 65,536 values is the right way to hold a set.

## What was tried & results

TPC-H on a Ryzen 5 3600 that other work shares, at scales 1 and 5, builds in turns.

**An EXISTS written by hand as an IN.** Before the planner did it, Q4 with other dates, in milliseconds at scale 5:

| Keys kept | 4 threads | 1 thread |
| ---: | ---: | ---: |
| 3,021 | 565 → 207 | 1,679 → 596 |
| 44,001 | 588 → 291 | 1,723 → 684 |
| 65,839, past a list's cap | 622 → 637 | 1,754 → 1,682 |

At scale 1 with 4 threads it gained with 18,721 keys (128 → 104) and lost with 37,257 (129 → 140) and Q4's own 57,218 (129 → 194). The hand's form also costs more steps than the planner's.

**What a list costs** goes by its values, and not by the rows tested: about 0.7 ms for 1,000, on one thread. So a set has to be tested on 50 rows for each value it may list.

**Building the list without sorting it** took 12 ms off 48 for 60,000 values on a tiny table. Q7, Q8 and Q9 did not gain visibly.

**A bitmap in place of the list.** Its best case, with the bits given and only the scan that finds the keys paid for:

| | 4 threads | 1 thread |
| --- | ---: | ---: |
| Q4, scale 5 | 599 → 338 | 1,765 → 686 |
| Q4, scale 1 | 125 → 88 | |
| Q12, scale 5 | 444 → 452 | 1,449 → 1,282 |
| Q12, scale 1 | 86 → 97 | |

**A set for an EXISTS before the rewrites** doubled Q21's time, from 303 tasks to 1,001. An EXISTS on more than equal keys, or of a table its reader reads too, now gets none.

**A stricter rule for sets that are guessed too large**, counting the rows their steps read four times, removed an 18% loss in the worst case of #907. It also gave up joins that take 0.35 to 0.40 of the time with a side of 1.1M rows, where the loss is only 3 to 6%.

## Decision

Partial. Lists stay, and the step that finds a set stops at the first value too many. Where the footers tell that a filter keeps too many keys, as in Q4, no step runs. The stricter rule was rejected.

A list now holds its numbers as bits itself (`wcol-predicate/src/list.rs`), where those take at most 16 bytes a number or 128 KiB. Before, the scan looked each row's key up in a hash table, which was 11% of Q9's processor time and 10.5% of Q7's. The list still travels as values, so nothing but the test changed. At scale 5 with 4 threads the processor time of Q7, Q8, Q9, Q17 and Q20 fell by 6 to 15%. Testing every list this way, however far apart its numbers, would have cost more memory than a list may hold.

Sending the bits from the step to the scan is open. It could help Q4, at most as the table shows, but not Q12 at 4 threads, and needs a second form of a set's values from the step to the scan.
