# Rows a window task (8, 2 and 1 million)

> **Adopted** · 2 million rows a task · [PR #902](https://github.com/davidgtonge/wcol/pull/902)

## Hypothesis

Window queries over full hits took longer with more memory: the first three rows of each `Title` 24 s with 1 GiB and 62 s with 12 GiB, on the same 4 threads. A window task was given 8 million rows, as a reducer is. That number was measured for a `GROUP BY` on Cloudflare, never for windows. More tasks of fewer rows should be quicker.

## What was tried & results

- **Where the time went.** Thread stacks taken every 3 s with 12 GiB showed one or two of the 4 threads in `Tail::cut` and the others with nothing to do. Under a rank's limit a task cuts the rows it holds each time three times as many have come as its last cut kept. While it does, it reads nothing, and a scan has two buffers for each task, so every scan soon waits on that one. With 1 GiB a task spills before it holds much, so its cuts are short.
- **Large sorts.** The first row of each `WatchID` ran fewer instructions with 12 GiB than with 1 GiB, but took 30% more cycles and 13 times the TLB misses: 16 tasks each sort 6 million rows.
- **2 million rows a task,** on a Ryzen 5 3600 (seconds; the medians of three runs at 10 million rows, one or two runs at 100 million; the same answers):

  | Query | Rows | Threads, budget | 8 million | 2 million | 1 million |
  | --- | ---: | --- | ---: | ---: | ---: |
  | First row of each `WatchID` | 10 M | 4, 4 GiB | 2.40 | 1.04 | 0.88 |
  | `COUNT(*)` over `Title` | 10 M | 4, 4 GiB | 4.31 | 2.29 | 2.05 |
  | Running sum over `RegionID` | 10 M | 4, 4 GiB | 1.65 | 0.98 | 1.01 |
  | `LAG` over `UserID` | 10 M | 4, 4 GiB | 1.25 | 0.80 | 0.77 |
  | First row of each `UserID` | 10 M | 4, 4 GiB | 0.46 | 0.38 | 0.39 |
  | First 3 rows of each `Title` | 100 M | 4, 12 GiB | 51.6 | 32.2 | 25.8 |
  | First row of each `WatchID` | 100 M | 4, 12 GiB | 18.3, 18.8 | 10.9, 11.7 | 9.1, 23.0 |
  | Running sum over `RegionID` | 100 M | 4, 12 GiB | 11.9, 11.5 | 12.0, 12.5 | 15.0, 14.2 |
  | `LAG` over `UserID` | 100 M | 4, 12 GiB | 8.3, 8.6 | 7.8, 10.0 | 8.4, 13.1 |
  | First 3 rows of each `Title` | 100 M | 12, 12 GiB | 48.0 | 25.1 | |
  | Running sum over `RegionID` | 100 M | 12, 12 GiB | 12.7 | 14.2 | |
  | `LAG` over `UserID` | 100 M | 12, 12 GiB | 6.3 | 7.0 | |

- **On GitHub's runners** (4 threads; Neoverse V3, then EPYC 9V45), 2 million rows a task took the first 3 rows of each `Title` of 100 million rows from 35.4 to 21.9 s and from 40.3 to 23.8 s, and the first of each `WatchID` from 9.7 to 7.3 s and from 16.4 to 10.9 s. Six queries over 10 million rows took 1.0 to 2.3 times less. `LAG` over 100 million was 4% and 9% slower. Nothing spilled more.
- **What more tasks cost.** Each has buffers from every scan, so rows that just fit in memory no longer do: with 1 million rows a task the running sum and `LAG` spilled 2.4 and 3.3 GB at 12 GiB, not 0.8 and 1.1. With 2 million they did so only on 12 threads.
- **Little memory:** at 256 MiB the time is the same, as the plan takes fewer tasks to fit.
- **No cut until every row has come** was as quick at 12 GiB as 2 million rows a task (31.8 s for each `Title`), but fails at 1 GiB, where the cut is what makes the rows fit.

## Decision

A window has a task for each 2 million rows. Queries with a rank's limit are still slower with 12 GiB than with 1 GiB (the first rows of each `Title` 32 s against 17). Cutting a few rows at a time would close more of that, for more code.
