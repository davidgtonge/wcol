# Compressing the tables a step writes for the next

> **Rejected**

## Hypothesis

A nested query's result goes to a temporary Parquet table, which the next graph reads once (`table_format` in `rust/wcol-plan/src/plan/job_plan/export.rs`). It is written uncompressed, a choice that had not been measured. Compressed with Snappy, less would reach the disk. That should pay at least where memory is short and a run waits for the disk (`file_at::keep_pace`).

## What was tried & results

Four queries that write large tables, one after another, on the bench box: ext4 over two mirrored NVMe disks, which other work shares. "Gathered" is the format an answer's file has: Snappy, with rows gathered into larger row groups and dictionaries built for them. The three took turns in each of 5 rounds. Times are the median wall time of all four queries.

| Threads | Memory | Plain | Snappy | Snappy, gathered |
|--:|:--|--:|--:|--:|
| 4 | 2 GiB cgroup, 1.5 GiB budget | 10.6 s | 13.4 s | 11.9 s |
| 4 | no cgroup, 12 GiB budget | 9.2 s | 10.0 s | 10.3 s |
| 1 | 2 GiB cgroup, 1.5 GiB budget | 19.3 s | 21.6 s | 21.4 s |
| 1 | no cgroup, 12 GiB budget | 17.8 s | 19.9 s | 20.1 s |

- **CPU:** Snappy took 8 to 11% more CPU time, and 15% more instructions, in all four.
- **The disk:** about a third less reached it in the cgroup, 720 MB against 1,120 at four threads. That was not worth the CPU on this disk. Without a cgroup none of it reached the disk before the run ended.
- **In the cgroup rounds vary widely**, 10.0 to 14.2 s for plain at four threads, and Snappy won some of them. Outside it, plain won every round.

## Decision

Rejected: step tables stay plain. A disk much slower than this one was not tried, and there the third less written may pay.
