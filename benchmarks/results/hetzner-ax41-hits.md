WCOL 4319bea7 is main before draft PR #73; WCOL be427e7a is main with #73 merged (the reducer count and scan floors sized to the
budget), measured alone at 256 MiB to 2 GiB with the same runner and limits (run hetzner-ax41-2026-12-20T11-18). Its line is
dashed.

ClickHouse here is 27.1.1.1029, the master build ClickHouse's installer fetched (as ClickBench's `clickhouse-parquet` install
does) when the box was set up; `cold-bench.yml` and `scripts/matrix/setup.sh` pin the 26.12.1.2964 release. Later runs on this
box keep 27.1.1.1029, so that they compare with these.

WCOL be427e7a's Q16, Q18 and Q32–Q34 at 1 and 2 GiB were run again with its own spill counters (run
hetzner-ax41-2026-12-20T12-20, and hetzner-ax41-2026-12-20T13-12 for the three at 1 GiB that another workload on the box
disturbed); a query's later undisturbed record replaces its earlier one. Their times moved by up to 3× between runs (Q32 at
1 GiB: 31–36 s hot before, 18.5 s in the rerun, its cold try 9.4 s) while the counters did not: spilled time under a hard
limit depends on how much of the spill the page cache, charged to the same limit, still holds when it is read back.

Where WCOL be427e7a was stopped for memory at 256 and 512 MiB, its own count stayed within its budget: run again under a
limit half as large again, its live heap peaked at 149–179 MiB and its reservations at 155–184 MiB of a 192 MiB budget (356
and 368 MiB of 384 for Q35 at 512 MiB), while the cgroup's anonymous memory reached 278–361 MiB (537 MiB). The 100–200 MiB
WCOL does not count is its process (about 25 MiB), the allocator's freed but not yet returned pages, and transparent huge
pages, which this box has set to `always`: with them disabled for the process, Q30's resident peak fell from 320–330 MiB to
243–252 MiB at the same 170 MiB live heap.
