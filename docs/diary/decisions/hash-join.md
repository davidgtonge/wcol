# A hash join beside the fused one

> **Adopted** · [PR #128](https://github.com/davidgtonge/wcol/pull/128) · [PR #192](https://github.com/davidgtonge/wcol/pull/192) · [PR #209](https://github.com/davidgtonge/wcol/pull/209) · [PR #256](https://github.com/davidgtonge/wcol/pull/256) · [PR #261](https://github.com/davidgtonge/wcol/pull/261) · [PR #862](https://github.com/davidgtonge/wcol/pull/862) · [PR #894](https://github.com/davidgtonge/wcol/pull/894) · [PR #898](https://github.com/davidgtonge/wcol/pull/898) · [PR #900](https://github.com/davidgtonge/wcol/pull/900) · [PR #901](https://github.com/davidgtonge/wcol/pull/901) · [PR #906](https://github.com/davidgtonge/wcol/pull/906)

## Hypothesis

WCOL first ran a `JOIN` only where it could be made into something else: two grouped queries of one source became one `GROUP BY` ([PR #95](https://github.com/davidgtonge/wcol/pull/95)), and a join to a query of one key became an `IN` ([PR #96](https://github.com/davidgtonge/wcol/pull/96)). That needed no new operator, but left most joins refused. A hash join on the exchange that `GROUP BY` and windows use already should run the rest without a second way to move rows.

## What was tried & results

- **One more task, not one more engine.** Each side's scans send their rows by the hash of the key. A join task holds one side's rows in a table, probes with the other's as they come, and ends in the same output stage as a scan. `LEFT`, `SEMI`, `ANTI` and `FULL JOIN` are kinds of that one task, tested against a nested loop, and `RIGHT JOIN` is a `LEFT JOIN` with its sides swapped.
- **Fusing stays, and comes first.** Where two queries can be one `GROUP BY`, there is nothing to join.
- **Spill ([PR #256](https://github.com/davidgtonge/wcol/pull/256)).** The first version failed a query whose build side did not fit. Rows now go to disk in parts by the key's hash, and a part that still does not fit is split again. No split parts the rows of one key, so of such a part the task builds the smaller side, whichever the plan chose ([PR #898](https://github.com/davidgtonge/wcol/pull/898)).
- **Which side to build.** At first the smaller of an `INNER JOIN`, and always the right of a `LEFT JOIN`. [PR #898](https://github.com/davidgtonge/wcol/pull/898) builds a `LEFT JOIN`'s smaller side too. [PR #900](https://github.com/davidgtonge/wcol/pull/900) counts a side after its filter: TPC-H Q12 took 13 to 20% less time on 4 and 8 threads. `SEMI` and `ANTI JOIN` build the right side still, as they can stop at a row's first match. Building their left was tried: five joins took 16 to 66% longer, and one, on a key of very few values, 61% less.
- **How many tasks.** A join of 2 million rows ran on one thread, as a task was sized by memory alone. A task for each 512K rows, up to the threads, took 9 to 16% off the TPC-H queries with joins on 4 and 8 threads ([PR #894](https://github.com/davidgtonge/wcol/pull/894)). [PR #901](https://github.com/davidgtonge/wcol/pull/901) made it 256K: another 20% off Q9 at scale 1. 128K gained Q9 more, but cost twice the extra processor time over six queries.
- **Sending fewer rows ([PR #862](https://github.com/davidgtonge/wcol/pull/862)).** On Q8, 99% of `lineitem`'s rows were sent to the join and dropped there. An inner join with a filtered side now implies an `IN` on the other, which its scans test: 18% off the 22 queries by geometric mean at scale 1, and 69% off Q8. See [sets that joins imply](../experiments/sets-that-joins-imply.md).
- **The lookup itself:** see [looking a join's rows up](../experiments/join-lookup.md).
- **NULL keys match nothing,** but one task held them all, as they have one hash. A `SEMI JOIN` to 12 million rows, 99 in 100 of them without a key, was refused in 256 MiB. Now no join holds them, and it runs in 64 MiB in 0.17 s ([PR #906](https://github.com/davidgtonge/wcol/pull/906)).

The times are from a Ryzen 5 3600 with other work on it, each against main as it was then, so they do not add up.

## Decision

Adopted on every host. On Workers it spills to R2 ([PR #261](https://github.com/davidgtonge/wcol/pull/261)). The planner fuses a join where it can, and runs a hash join where it cannot. There is no sort-merge join, and a join needs an equality of its two sides, unless one of them is a single row.
