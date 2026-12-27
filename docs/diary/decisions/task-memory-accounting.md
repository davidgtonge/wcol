# Explicit task memory floors (`bytes_for`) and pooled growth grants

> **Adopted** · [task-memory.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/task-memory.md) · [native-host.md](https://github.com/davidgtonge/wcol/blob/main/docs/native-host.md) · [PR #34](https://github.com/davidgtonge/wcol/pull/34) · [PR #73](https://github.com/davidgtonge/wcol/pull/73)

## Hypothesis

For a memory budget to be a real guarantee—not an estimate—every task must declare its exact minimum allocation upfront (`bytes_for`) before running, and any dynamic growth (hash tables, sort buffers, row outputs, spill block pools) must request an explicit grant from a shared budget pool that can refuse and trigger spilling.

## What was tried & results

- Unified each task's memory into one pure floor formula (`bytes_for`) covering tables, workspaces, spill I/O buffers, stream carries, and row outputs ([PR #34](https://github.com/davidgtonge/wcol/pull/34)).
- Built budget-aware native planning ([PR #73](https://github.com/davidgtonge/wcol/pull/73), merged) so the planner scales scan windows, reducer counts, and floors to fit tight host budgets (down to 256 MiB on ClickBench full hits), raising 256 MiB query completion from 9/43 → 25/43 before THP fixes ([PR #86](https://github.com/davidgtonge/wcol/pull/86)).
- Built with the counting allocator (`alloc-track-native`), `run_native` measures each task's heap around its own calls and fails a task whose heap passes its floor plus grants (`NativeError::OverHeld`). In CI that covers four of `wcol`'s test programs (`row_memory`, `job_plan`, `quantiles` and the feature matrix) and every `native_bench` run: the `answers` job, the speed gate and `bench.yml`. The rest of `cargo test` runs without it; the aggregation sims check each step against `bytes_for` instead.

## Decision

Adopted exact `bytes_for` floors + pooled dynamic grants as a hard architectural invariant, enforced by `alloc-track-native` in those tests and every `native_bench` run in CI.
