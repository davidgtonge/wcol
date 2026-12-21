# Deterministic CI speed gate (cachegrind + exact work counters)

<!-- area: planning-runtime -->

> **Adopted** · [speed-gate.md](https://github.com/davidgtonge/wcol/blob/main/docs/speed-gate.md) · [PR #8](https://github.com/davidgtonge/wcol/pull/8)

## Hypothesis

GitHub-hosted runners vary 10–20% in wall-clock time from run to run, making wall-time regression gates too noisy to block PRs. Gating CI on deterministic work volumes (bytes spilled, frames sent, keys hashed, grants) and single-threaded `cachegrind` instruction counts should catch performance and memory regressions with near-zero flake.

## What was tried & results

- Built `scripts/speed-gate.ts` running 13 ClickBench queries on committed `hits_subset_500k.parquet` under the single-thread executor (64 KiB reducer tables so 8 queries exercise spill) plus 2 shared-budget queries (`Q32 shared`, `A3 shared` at 32 MiB).
- **Exact counters (0% slack):** All 3,147 non-timing fields of the report matched exactly over three single-thread runs. Across macOS arm64, Linux arm64 and Linux x86-64, the volumes and counts of work (`spilled_bytes`, `spill_runs`, `widenings`, `decompressed_bytes`, `keys_hashed`, `frame_bytes`, `grants`, `refusals`, etc.) are identical; peak bytes differ by under 0.02% and allocations by up to 0.3%, inside their 1–3% slack.
- **Instructions (1% slack):** Measured with `valgrind --tool=cachegrind --vex-guest-chase=no` (disabling branch chasing so untaken branches are not counted). Counts repeat to ~1 part in 10⁶ (e.g. ±1,000 instructions in 1.09B on Q9). Runs in ~44 s on an M4 and in parallel with `check` on CI.

## Decision

Adopted the deterministic speed gate on every PR. Wall-clock benchmarks on full hits (`bench.yml`) run on every push to `main`, on PRs labelled `bench`, and by hand, while `speed-gate` catches instruction, allocation, and spill regressions on every PR.
