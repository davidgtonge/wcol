# Sets that joins imply: which to try, and how to hold them

> **Partial** · adopted: [#862](https://github.com/davidgtonge/wcol/pull/862), [#907](https://github.com/davidgtonge/wcol/pull/907), [#908](https://github.com/davidgtonge/wcol/pull/908), [#909](https://github.com/davidgtonge/wcol/pull/909) and sets for an EXISTS · adopted since: a list that holds its numbers as bits, and bits sent from the step to the scan ([#931](https://github.com/davidgtonge/wcol/pull/931)) · not adopted: a stricter rule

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

Sending the bits from the step to the scan was open then. It is how integer sets travel now, as the next section says.

## Since then: integer sets as bits ([#931](https://github.com/davidgtonge/wcol/pull/931))

**The idea.** The cap of 65,536 was the list's. Each value was a literal in the query, copied into every scan's program and compiled there. Now the integers that a step finds become bits once, straight from its rows, and every scan on the host tests the same ones. A set may take a 32nd of the memory, and is counted in what the host reserves. Texts, and integers too far apart for that, stay lists under the old cap.

On the same Ryzen 5 3600, four threads, 8 GiB, medians of 3 runs at scale 5 and 5 at scale 1, in milliseconds. All 22 TPC-H answers were the same before and after.

| | Scale 5 | Processor | Scale 1 | Processor |
| --- | ---: | ---: | ---: | ---: |
| Q3 | 424 → 368 | −17% | 104 → 89 | −21% |
| Q4 | 541 → 192 | −64% | 110 → 74 | −47% |
| Q5 | 669 → 458 | −35% | 149 → 115 | −33% |
| Q7 | 395 → 341 | −4% | 98 → 82 | −6% |
| `lineitem` with 15% of `orders` | 421 → 272 | −37% | 85 → 64 | −29% |
| `lineitem` with 45% of `orders` | 520 → 468 | −18% | 109 → 97 | −18% |
| `lineitem` with half of `part` | 609 → 491 | −21% | 95 → 78 | −18% |

No other query lost more than 4%, and Q2 and Q16 gained up to 13%.

**The rules for when a set pays** were measured again, as a value now costs next to nothing:

- *Rows kept from the join for each row read to find the set:* from 4 to 0.5, where the keys lie close enough to be bits: at most 64 integers apart for each row. At 4, no set of `orders` could ever pay for `lineitem`, which has only four rows for each order. That, and the cap, is why Q5 had gained nothing. At 1, Q5 lost its gain again. At 0.25, Q7 was 18% and Q8 28% slower.
- *The part of the big column's values that a set may have:* from 50 to 70%. A step for 94% of `orders`, run as the footers did not tell that it would find too many, was wasted: 12% more processor time at scale 5, 9% at scale 1.
- *The same of keys further apart,* which can only be a list: still 4. At 0.5, a join of the 500k sample to itself on `WatchID` read all its rows for a list that proved too long, and took 35% more instructions. The speed gate found it.
- *Rows for each value:* still 50, but only of a list. At 10, joins with lists of keys far apart took 1.4 to 2.1 times as long.
- *Sets in one another:* still three. A fourth gained nothing.

Sets are now tried from the cheapest, and each is worth only the rows that those before it keep.

**When memory is short.** A step's rows were first given the same room as the set. Within 750 MiB the step for 45% of `orders` then ran, found too many, and was thrown away: 15% slower than no set. With four times the room it is 10% faster. A job that is refused with sets now runs again from its start with none. Before, only the refused graph was planned without them, and the steps planned before it could then be taken for one another: Q11 failed from 88 to 176 MiB, and Q2 at 88, with an error about a Parquet footer. Of 459 pairs of a query and a memory size from 48 to 176 MiB, at scale 1, 331 ran before and 337 run now: Q11 from 120 MiB. Two were lost. Q17 is refused at 72 MiB: its scans no longer set room aside for a list, so each of the four may hold 3 MiB and not 2, and the graph is 1.9% over. `lineitem` with 15% of `orders` is refused at 48 MiB: the rows of its step are held beside its last graph, where a scan then lacks room for a page, and a job does not start again once that graph runs.

**Q21 gets none, still.** With a set in each `EXISTS`, its four lookups of `lineitem` no longer become one grouping, so it is read and grouped four times: 437 tasks and not 237, and 1.6 times as long. The set would have to be added after those lookups are made one (`sql_parser/beside.rs`).
