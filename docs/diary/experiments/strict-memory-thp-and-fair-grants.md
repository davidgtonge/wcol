# Hard memory bounds: THP off below 4 GiB, fair grants, and buffer zeroing

<!-- area: memory-spill -->

> **Adopted** (THP off below 4 GiB & `alloc_zeroed` merged; THP off at every budget rejected; fair grants & skip-zeroing rejected) · [PR #73](https://github.com/davidgtonge/wcol/pull/73) · [PR #86](https://github.com/davidgtonge/wcol/pull/86) · [PR #106](https://github.com/davidgtonge/wcol/pull/106) · [`c45d42e6`](https://github.com/davidgtonge/wcol/commit/c45d42e6) · [`34b38e88`](https://github.com/davidgtonge/wcol/commit/34b38e88) · [`22cc4407`](https://github.com/davidgtonge/wcol/commit/22cc4407)

## Hypothesis

WCOL accounts for every heap reservation, yet three memory-management questions arose under tight budgets and multi-core runs: whether equal per-reducer grant caps prevent starvation, whether avoiding eager buffer zeroing speeds up scan open, and why Linux cgroup v2 (`memory.max`) OOM-killed queries whose accounted live heap stayed under budget.

## What was tried & results

- **Fair per-reducer grant caps (branch `claude/ws-g-fair-grants`, [`c45d42e6`](https://github.com/davidgtonge/wcol/commit/c45d42e6)):** Capping each reducer's share equally left pool memory idle whenever the pool could fund only some doublings—on full hits Q4, it caused 128 refusals and 481 MiB of spills vs zero with FCFS. **Rejected**; kept first-come-first-served grants.
- **Skip-zeroing on open vs allocator `alloc_zeroed` ([`34b38e88`](https://github.com/davidgtonge/wcol/commit/34b38e88) → [`22cc4407`](https://github.com/davidgtonge/wcol/commit/22cc4407)):** Manually tracking unzeroed buffer prefixes in safe Rust gained nothing on full hits (44.6 s vs 43.9 s; Q2 −11%) and was reverted in [`34b38e88`](https://github.com/davidgtonge/wcol/commit/34b38e88). Replacing `reserve + resize` with OS-backed zeroed allocations (`vec![0; n]` / `alloc_zeroed`, [`22cc4407`](https://github.com/davidgtonge/wcol/commit/22cc4407)) cut Linux scan-open time 60–80% and minor faults 20–33%.
- **Transparent Huge Pages under cgroups ([PR #86](https://github.com/davidgtonge/wcol/pull/86), merged):** At a 256 MiB cgroup (192 MiB engine budget, after [PR #73](https://github.com/davidgtonge/wcol/pull/73)), 15 queries died (11 OOM-killed at 251–255 MiB anon, 4 thrashed) despite live heap staying ≤184 MiB. `/proc/<pid>/smaps` traced the entire gap to mimalloc's 2 MiB THP arenas (`anon_thp`). Calling `prctl(PR_SET_THP_DISABLE)` for budgets <4 GiB dropped peak anon to 142–212 MiB and made **all 15 stopped queries pass** (plus Q35 at 512 MiB). Also tested `purge_delay=0`, which cut leftover anon to <5 MiB but cost **+30% wall time**—dropped in favour of keeping the 1 s purge delay.
- **THP off at every budget ([PR #106](https://github.com/davidgtonge/wcol/pull/106), closed unmerged):** A Hetzner grid showed memory stalls growing with cores at 8 and 32 GiB, where THP stays on, so #106 turned huge pages off at every budget. An AWS x86 confirm run (c7a.4xlarge, AMD EPYC Zen 4) found it 10–19% slower on all five queries tested, even with the page cache full: the compaction stall was 0.3–0.6 s, but huge pages cut dTLB misses 5–15×. Closed; THP stays on from 4 GiB.

## Decision

Adopted `prctl(PR_SET_THP_DISABLE)` below 4 GiB only ([PR #86](https://github.com/davidgtonge/wcol/pull/86); `alloc_track::fit_pages_to_budget`), not at every budget ([PR #106](https://github.com/davidgtonge/wcol/pull/106) closed), allocator-zeroed scan buffers ([`22cc4407`](https://github.com/davidgtonge/wcol/commit/22cc4407)), and FCFS grants ([`c45d42e6`](https://github.com/davidgtonge/wcol/commit/c45d42e6)).
