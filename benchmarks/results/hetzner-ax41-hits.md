**Do not compare core counts in this section.** The disk appears to have changed speed partway through this run, so times on 1 and 2 cores and times on 4 and 6 are not alike where queries spill. Engines within one configuration can still be compared, because they took turns. The [Scaling page](https://wcol.dev/scaling/#cores) has the run of 22 December, whose core counts can be compared.

The grid is one run, hetzner-ax41-2026-12-20T21-26 (7 h 48 min): WCOL a289c3b6 (main), DuckDB 2.0.1 and ClickHouse
26.12.2.9, the release `setup.sh` and `cold-bench.yml` pin. Each ran on 1, 2, 4 and 6 physical cores, one engine thread a
core, under hard memory limits from 256 MiB to 32 GiB, taking turns query by query. Four measurements that other work on the
box disturbed were run again at the end, undisturbed, and replace the first: ClickHouse's Q34 at 4 cores and 32 GiB and Q20
at 6 cores and 32 GiB, and DuckDB's Q27 at 6 cores and 4 GiB and Q3 at 2 cores and 1 GiB.

What did not complete:

- WCOL: only Q23 at 1 core and 256 MiB, which fails with `PageTooLarge`: a page needs more than the budget allows, and page
  sizes are not yet planned.
- DuckDB: out of memory, by its own error, the OOM killer or (Q16) the thrash rule; at 1 core and 256 MiB, also four
  timeouts (Q15, Q28, Q30, Q32).
- ClickHouse: its own memory-limit errors (code 241). Its Q3 is a wrong answer wherever it ran (`avg(Int64)` sums in a
  wrapping `Int64`). Its Q28 matches DuckDB's once the reference is asked with `(?s)`, as ClickHouse's `.` matches newline
  (`dotMatchesNewline` in `scripts/matrix/engines.ts`).

**Where WCOL loses to ClickHouse at large memory.** Each query's best hot try at 6 cores and 32 GiB, WCOL against
ClickHouse: Q18 5458 ms against 952 ms, Q32 5004 against 1071, Q28 5028 against 2585, Q34 4350 against 2094, Q33 4413
against 2235, Q16 1397 against 554, and Q13 1218 against 439. Those seven are 16.9 s of the 20.3 s between the totals. At
8 GiB, ClickHouse's Q33 and Q34 take 9.3 s and 9.8 s against WCOL's 5.0 s each, and they are 14.8 s of the 15.2 s
ClickHouse gains from 8 to 32 GiB.

**Earlier runs** (`earlier/`, not in the charts): the first runs on this box, at 4 cores only, with WCOL 4319bea7 (main
before #73), be427e7a (#73 merged), DuckDB 2.0.1 and ClickHouse 27.1.1.1029, the master build its installer fetched. The
grid repeats them with later builds. What they showed:

- #73 took WCOL at 256 MiB from 9 to 25 queries and at 512 MiB from 24 to 41.
- Where be427e7a was stopped for memory, its own count stayed within its budget: its live heap peaked at 149–179 MiB of a
  192 MiB budget, while the cgroup's anonymous memory reached 278–361 MiB. The difference is the process, the allocator's
  retained pages and transparent huge pages, which this box sets to `always`.
- WCOL's own spill counters repeated from run to run while spilled times moved by up to 3×: under a hard limit, the page
  cache, charged to the same limit, decides how much of the spill is still cached when it is read back.

**Lab runs** (`lab/`, not in the charts): WCOL spill variants side by side (`--wcol-variants`) on the queries that spill, at
4 cores.

- LZ4-compressed spill against main 4735e97b, in two rounds at 512 MiB, 1 GiB and 2 GiB. The geometric-mean speedup was
  1.42×, 1.41× and 1.32× for 0c265dbd, and 1.28×, 1.28× and 1.33× for 19c26f98 (lz4-host).
- 5ba0101a (lz4-fast) at 1 and 2 GiB was 1.30× and 1.51× faster than main, and 0.98× of 0c265dbd at both.
- At 1 GiB, Q33 took 24–37 s with LZ4 spill (9e751a5b) against main a8093bca's 71–78 s, and Q18 27–30 s against 40–43 s.
