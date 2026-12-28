# A receiving table past half its room

> **Open** (the cost is measured, no change is built)

## Hypothesis

Before its first spill, a reducer's table grows into at most half of what it and its blocks share (`receiving_room`, [partitioned-spill.md](../../../rust/wcol-aggregate/docs/partitioned-spill.md)), so that a first spill still fits in memory. Groups that take more than half of the memory and less than all of it are then set aside in blocks and rebuilt, though one table each would have held them.

## What it costs (2026-12-27)

`native_bench` without engine changes, all of ClickBench's hits (100 million rows), 4 threads, 128 reducers, the best of 3 runs.

Q32, whose groups take 4,065 MiB:

| Memory, MiB | Xeon 8573C, ms | Neoverse-N2, ms | Blocks kept in memory, MiB | Most reserved, MiB |
| ---: | ---: | ---: | ---: | ---: |
| 4,096 | 5,748 | 3,326 | 2,046 | 4,061 |
| 6,144 | 6,136 | 3,656 | 2,043 | 5,087 |
| 7,936 | 6,719 | 4,154 | 2,044 | 5,956 |
| 8,192 | 6,788 | 4,102 | 2,043 | 8,042 |
| 8,448 | 4,217 | 2,730 | 0 | 4,075 |
| 9,216 | 4,195 | 2,726 | 0 | 4,066 |

At 8,192 MiB the tables had taken 99.5% of the groups when they first spilled. Nothing is written to files at any of these sizes, and the host refuses no growth.

It is the same for the other large groupings, each at its own size. The memory given is the last size timed with blocks and the first without:

| Query | Memory, MiB | Times as long below the line, Xeon | Neoverse | What filled the table |
| --- | --- | ---: | ---: | --- |
| Q16 | 4,096 and 6,144 | 1.76 | 1.70 | key bytes |
| Q18 | 10,240 and 11,264 | 1.67 | 1.74 | key bytes |
| Q32 | 8,192 and 8,448 | 1.61 | 1.50 | groups |

Q33 keeps blocks only at 2,048 MiB, the least that was timed.

- **The half has its use.** Groups that do not fit after all are inserted twice, and the further the table grew first, the more that costs: Q32 takes 18% longer at 8,192 MiB than at 4,096 on the Xeon, and 23% on the Neoverse.
- **The line moves with the floors.** Over a copy of the file with fewer columns, whose scans reserve 317 MiB rather than 385, Q32 keeps no blocks at 8,192 MiB.

## To try

1. Past the half only where the footers' upper bound on the groups fits the whole share, so that nothing is guessed. That should cover Q32. The loser to measure is a reducer that gets more than its even part of the groups.
2. For Q16 and Q18, whose bound does not fit, a projection at the half from the groups so far and the rows to come, as `spill::projected` makes in a rebuild. To count: how often it is wrong over the large groupings at 2 to 12 GiB.
