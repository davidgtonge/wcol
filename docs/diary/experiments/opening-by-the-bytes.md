# What opening a graph's tasks costs

> **Open** (the repeated work before opening is mostly gone, the memory is as it was) · [PR #761](https://github.com/davidgtonge/wcol/pull/761)

## Hypothesis

On small tables a short query spends a large part of its time opening tasks, before a row is read. That is either work done for each task that could be done once for the graph, such as decoding a program, or memory touched for the first time.

## What was counted (2026-12-27)

`native_bench` over the first 3 million rows of ClickBench's hits, 4 threads. The times are the medians of 21 runs in one process, summed over the tasks; the instructions are callgrind's on x86-64.

| | Q7 | Q10 | Q24 |
| --- | ---: | ---: | ---: |
| Tasks | 5 | 133 | 5 |
| Memory taken as they open, MiB | 24 | 199 | 45 |
| Opening, ms: Xeon 6975P-C | 1.4 | 19.3 | 4.6 |
| Opening, ms: Neoverse-N2 | 0.7 | 6.9 | 1.2 |
| Its part of all passes' time: Xeon | 12% | 24% | 5% |
| Its part of all passes' time: Neoverse | 10% | 16% | 2% |
| Its part of all instructions, x86-64 | 2.2% | 4.7% | 0.5% |

- **The time goes with the bytes, not with the instructions.** The bytes over the time are 10 to 18 GB/s on the Xeon and 30 to 39 GB/s on the Neoverse, for all three queries: about how fast memory is cleared. mimalloc hands out memory that earlier runs used, which has to be cleared. That is a reading of the ratio: the clearing was not timed by itself, nor told from first touches in a new process.
- **Q10's 199 MiB** are 4 scans of 17.6, 128 reducers of 0.93 and a finaliser of 8.7.
- **Before anything opens,** the host worked out each reducer's floor and table and encoded its program, on one thread: another 4.4% of Q10's instructions, for 128 reducers that differ in their partition alone. A third of that time was for the table's catalog, which each reducer's program has whole: all 105 columns, where the query names two.

## Kept: reducers alike worked out once

[PR #761](https://github.com/davidgtonge/wcol/pull/761) works out the floor and table of reducers that differ in their partition alone once. What the host does before anything opens took Q10 1.11 ms and takes 0.46 on the Xeon, and 1.50 and 0.59 on the Neoverse. That is 0.6 and 1.0 ms of the 14.3 and 11.7 of the query.

## Not kept: a reducer's columns numbered anew

Each reducer was given a catalog of the columns it names, numbered by their places in it. The planner's tests passed, and the first queries that ran failed with `Decode { error: Schema }`. A frame's schema has the column number of every aggregate but a `COUNT`, and a reader checks its fingerprint, so a reducer has to number columns as its scans do. The check caught a planner that numbered them two ways, which is what it is for.

## To try

1. A reducer's catalog as pairs of a number and a column, of those it names, if what is left of encoding and decoding it still shows. It changes the program's wire.
2. Opening less memory, or not clearing what is written before it is read. It is the larger part, and belongs with how large a table opens ([a receiving table past half its room](receiving-table-past-half.md)). Making edge buffers late only moved the cost ([reducer count](reducer-count-and-port-costs.md)).
