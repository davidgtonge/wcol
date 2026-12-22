# Cross-engine profiling: hot/cold ClickBench & cgroup resource matrix

<!-- area: planning-runtime -->

> **Adopted** (drove footer cache, budget planner & THP fix; harnesses in PR #71 & #75) · [PR #30](https://github.com/davidgtonge/wcol/pull/30) · [PR #40](https://github.com/davidgtonge/wcol/pull/40) · [PR #59](https://github.com/davidgtonge/wcol/pull/59) · [PR #71](https://github.com/davidgtonge/wcol/pull/71) · [PR #75](https://github.com/davidgtonge/wcol/pull/75)

## Hypothesis

Comparing WCOL against DuckDB, ClickHouse, Polars, and DataFusion on the **same runner** under ClickBench's exact hot/cold protocols and hard Linux cgroup v2 CPU/memory limits should separate real architectural gaps from protocol artefacts (server startup, metadata caching, page-cache eviction).

## What was tried & results

- **Hot queries & ClickHouse profiling ([PR #30](https://github.com/davidgtonge/wcol/pull/30), [#40](https://github.com/davidgtonge/wcol/pull/40), [#59](https://github.com/davidgtonge/wcol/pull/59), closed labs):** Ran ClickHouse, DuckDB 2.0.1, and WCOL on one runner with `perf stat`/`perf record` and ClickHouse `ProfileEvents`. Exposed per-query Parquet footer parsing cost (7–23 ms → 2–8 ms by grouping chunks per leaf) and allocator differences.
- **Cold-start & 5-engine benchmark ([PR #71](https://github.com/davidgtonge/wcol/pull/71), open):** Verified 0 B of `hits.parquet` in page cache (`fincore`) before every cold try. In this lab run WCOL had the lowest cold score by ClickBench's formula on both arches (**1.015** arm64 / **1.024** x86 vs DuckDB 1.369 / 1.775, ClickHouse 1.729 / 2.435, DataFusion 1.503 / 2.047, Polars 2.406 / 3.000), driven by 54–129 ms startup vs ClickHouse's 682–872 ms. ClickHouse remained faster on hot queries (1.069–1.091 vs WCOL 1.753–1.899).
- **Hard cgroup v2 resource matrix ([PR #75](https://github.com/davidgtonge/wcol/pull/75), open):** Hetzner AX41 (Ryzen 5 3600, 6 physical cores; runs on 1, 2, 4 and 6 of them, swap off, page cache charged to `memory.max`, 256 MiB to 32 GiB):
  - Before budget planning: WCOL completed 9/43 at 256 MiB (ClickHouse 1/43, DuckDB 20/43) and 43/43 at 1 GiB (DuckDB 42/43).
  - Exposed both planner floors and mimalloc THP OOMs, raising WCOL 256 MiB completion from 9/43 → 25/43 ([PR #73](https://github.com/davidgtonge/wcol/pull/73)) → 40/43 ([PR #86](https://github.com/davidgtonge/wcol/pull/86)), with remaining `DictionaryTooLarge` addressed in [PR #90](https://github.com/davidgtonge/wcol/pull/90).
  - On the later grid (main `a289c3b6`), WCOL completed every cell but one: Q23 at 1 core and 256 MiB failed with `PageTooLarge` (42/43), because page sizes aren't planned. [PR #103](https://github.com/davidgtonge/wcol/pull/103) (merged) fixes it by giving a read-back's scans seven eighths of the budget; at 192 MiB it answers 43/43.

## Decision

Closed exploratory labs [#30](https://github.com/davidgtonge/wcol/pull/30), [#40](https://github.com/davidgtonge/wcol/pull/40), and [#59](https://github.com/davidgtonge/wcol/pull/59); consolidated methodology into [PR #71](https://github.com/davidgtonge/wcol/pull/71) and [PR #75](https://github.com/davidgtonge/wcol/pull/75). Directly yielded leaf grouping ([PR #38](https://github.com/davidgtonge/wcol/pull/38)), footer caching ([PR #56](https://github.com/davidgtonge/wcol/pull/56)), budget-aware planning ([PR #73](https://github.com/davidgtonge/wcol/pull/73)), and THP control ([PR #86](https://github.com/davidgtonge/wcol/pull/86)).
