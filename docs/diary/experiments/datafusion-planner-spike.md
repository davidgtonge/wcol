# DataFusion Wasm SQL planner spike vs custom `wcol-plan`

<!-- area: planning-runtime -->

> **Rejected** (kept custom `wcol-plan` crate) · branch `spike/df-planner-minimal`

## Hypothesis

Compiling Apache DataFusion's SQL frontend and logical optimiser (`datafusion-sql` + `datafusion-optimizer`) to Wasm could give WCOL broad SQL coverage without building and maintaining a custom SQL planner.

## What was tried & results

- Spiked a minimal DataFusion planner Wasm module on branch `spike/df-planner-minimal` returning optimised logical plans, with scripts measuring Wasm bundle size, cold startup latency in Node and Workers, and verifying no execution/codec crates leaked into the bundle.
- Even stripped to logical planning only, embedding and patching `datafusion-sql` pulled in ~166k lines of patched crate code, significantly inflating Wasm bundle size and compile/startup footprint while still requiring translation into WCOL's bounded-memory physical task graph (`GraphHost`).

## Decision

Dropped the DataFusion feature and kept WCOL's small, self-contained `wcol-plan` crate. Subsequent SQL coverage—CTEs ([PR #65](https://github.com/davidgtonge/wcol/pull/65), [#70](https://github.com/davidgtonge/wcol/pull/70), [#74](https://github.com/davidgtonge/wcol/pull/74)), window functions ([PR #81](https://github.com/davidgtonge/wcol/pull/81)), and randomized ClickBench expressions ([PR #69](https://github.com/davidgtonge/wcol/pull/69), [#91](https://github.com/davidgtonge/wcol/pull/91), [#92](https://github.com/davidgtonge/wcol/pull/92))—was built directly on `wcol-plan`'s typed plan shapes ([PR #12](https://github.com/davidgtonge/wcol/pull/12)).
