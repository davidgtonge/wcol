# Looking a join's rows up: what the table holds and how a batch probes it

> **Adopted:** a word a key, a filter in the table's spare bits, starts found for a whole batch · not adopted: more heads, keys as places, open addressing

## Hypothesis

A join task wrote every row's key as bytes, hashed it again, and found each probe row's matches one row at a time through four vectors. Most joins are on one integer, which is its own key. Comparing words, and finding where a whole batch's chains start before walking any, should take much of the lookup's time away.

## What was tried & results

First a loop of its own, without the engine: tables of 2,000 to 1.7M rows, 1,024 probe rows at a time, on an M-series Mac and a Ryzen 5 3600. Nanoseconds a probe row on the Mac, for a table of 200,000 rows:

| Table | every row matches | half do | 5% do |
| --- | ---: | ---: | ---: |
| Chains, a head a row | 8.3 | 10.3 | 6.1 |
| ... with a filter in the heads' spare bits | 9.4 | 5.6 | 2.1 |
| ... and two heads a row | 5.9 | 3.6 | 1.7 |
| Chains, four heads a row | 3.5 | 5.7 | 2.9 |
| A place for each integer of the keys' range | 1.7 | 3.7 | 1.2 |

Open addressing, a tag in each slot and two slots a row, was timed in another run, beside the first of these: 0.5 of its time where every row matches, 0.5 where half do, and 1.1 at 5%. Rows grouped by bucket rather than chained took two to five times as long to build.

Then in the engine: TPC-H at scale 5 on the Ryzen, 4 threads, processor time over Q3, Q5, Q9, Q10, Q12, Q13, Q21 and Q22 against what was there:

| Table | |
| --- | ---: |
| A word a key, a head a row | -9.6% |
| ... and a filter | -10.0% |
| ... and two heads a row | -11.7% |
| ... and a place for each integer, where the keys are dense | -10.9% |
| A word a key, four heads a row, no filter | -8.9% |

A second run of a filter with one head a row and with two, over Q3, Q9, Q12 and Q21, could not tell them apart (-9.8% and -9.7%).

Q21 is slower below about 1,140 MiB, which looked like its joins at first. They are granted all they ask for there: its `GROUP BY` spills.

## Decision

Adopted: a word a key, which is the key itself for one integer and its hash otherwise, with the whole key compared after it, and a filter in the heads' spare bits with one head a row. It takes less memory than before for a key of one integer. What the lookup still costs is about 7% of these queries, so the other layouts' gains in the loop do not show.
