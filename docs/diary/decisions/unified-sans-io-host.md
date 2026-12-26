# One Sans-I/O graph runner across native, browser, and Cloudflare

> **Adopted** · [crate-layout-migration.md](https://github.com/davidgtonge/wcol/blob/main/docs/diary/records/crate-layout-migration.md) · [one-host.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/one-host.md) · [PR #6](https://github.com/davidgtonge/wcol/pull/6) · [PR #9](https://github.com/davidgtonge/wcol/pull/9) · [PR #12](https://github.com/davidgtonge/wcol/pull/12)

## Hypothesis

Maintaining separate execution engines or session loops for native processes, Cloudflare Durable Objects, container reducers, and the browser multiplies bugs and drift. Composing small computational kernels (`wcol-parquet`, `wcol-aggregate`, `wcol-predicate`) into one Sans-I/O task runner (`wcol-exec`) driven by typed physical plans should let every host execute identical operators.

## What was tried & results

- **Typed plan shapes ([PR #12](https://github.com/davidgtonge/wcol/pull/12), merged):** Replaced ad-hoc planner flags with an explicit typed `Shape` enum (`wcol-plan`'s `physical_plan/shape.rs`) matched exhaustively when building the physical task graph.
- **Unified container reducer ([PR #6](https://github.com/davidgtonge/wcol/pull/6), merged):** Moved the Cloudflare container reducer onto the native host running one task, deleting its bespoke session loop and spill implementation.
- **Browser Web Worker host ([PR #9](https://github.com/davidgtonge/wcol/pull/9), merged):** Wired browser SQL execution onto the exact same graph runner via Wasm.
- **Legacy retirement:** Deleted `GraphHost`, `BatchQuery`, and the legacy scanner/engine crates once all queries ran on `wcol-exec`.

## Decision

Standardised on one Sans-I/O execution core (`wcol-exec`) driven by narrow I/O adapters for native threads, browser Web Workers, Cloudflare Durable Objects, and Containers.
