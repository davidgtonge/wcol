# Reducer v2: agent guidelines

These apply to `rust/wcol-reducer-v2` on top of the repository's `AGENTS.md`.

## Rust coding principles

- **Minimize code.** Prefer fewer lines, types, dependencies and abstractions. Remove unnecessary indirection.
- **Centralize ownership, decentralize computation.** State has one clear owner (`Reducer`). Functions operate on narrowly borrowed portions of that state.
- **Separate state from behaviour.** Prefer plain structs, enums and functions over stateful objects.
- **Make state explicit.** Keep configuration (`Config`), authoritative state, derived state (`Dims`, the table index) and workspace (`Workspace`) apart. Avoid hidden mutable state.
- **Make invalid states unrepresentable.** Use enums for mutually exclusive lifecycle phases (`Phase`, `Sink`, `AfterSeal`) rather than combinations of flags and optional fields.
- **Write allocation-free kernels.** Accept borrowed inputs and caller-provided output and scratch buffers. Allocate only at provisioning boundaries (`Reducer::new`, growing a full part of the table, the first spill), never in a kernel or a hot loop.
- **Reuse memory.** Prefer bounded, contiguous buffers. Make capacity, valid lengths and data lifetimes explicit.
- **Use Sans-I/O.** Keep computation independent of networking, storage, clocks and async runtimes. External effects are `Action`s; their results come back as `Event`s.
- **Make progress explicit.** Long-running work must suspend and resume without losing or duplicating work. Exactly one operation is pending at a time; stale and duplicate completions are ignored.
- **Separate orchestration from computation.** State machines (`lib.rs`, `spill.rs`) coordinate; kernels (`agg`, `table`, `frame`, `stream`) compute. Use ordinary function calls for internal operations.
- **Keep concurrency local.** Prefer parallel kernels on disjoint memory over shared mutable state.
- **Avoid speculative abstractions.** Introduce traits, generics and wrappers only when they solve a concrete problem.
- **Prefer safe Rust.** The library is `#![forbid(unsafe_code)]`. Introduce `unsafe` only for a demonstrated, measured benefit, with its invariants documented.
- **Measure performance.** Benchmark throughput, allocations and peak memory before optimizing, and compare before and after under the same conditions.
- **Test invariants.** Verify correctness across batch sizes, execution order, buffer reuse, capacity limits and suspension boundaries.

## Invariants the tests enforce

- A reducer never holds more than `Reducer::bytes_for(&config)`: its table at the config's size, its spill and merge blocks, and the one old buffer a growing part holds beside its new one, bounded by arithmetic (each part grows from at most half its size; the index is freed before its new one is allocated). One opened at full size that spills holds exactly that. `Reducer::new` opens with less: a table of `start_groups`, and no spill or merge blocks. `step` allocates only to grow the part of the table that ran out, to about double and at most the config's size, and those blocks at the first spill.
- A table that grows spills exactly where one opened at full size does: the same runs, spilled bytes and output.
- Allocation is fallible: an oversized config returns `ConfigError::TooLarge` before allocating, and allocator refusal returns `ConfigError::OutOfMemory` from `new`, or fails the reducer with `Error::OutOfMemory` from `step`, after which nothing reads its table.
- Output matches the engine's own partial merge (`merge_partial_snapshots`) under fragmentation, interleaving, tiny tables, spills, stale completions and I/O failures.
- A spill run counts only once sealed; merged runs are discarded; no run outlives the job.
- Every encoded frame fits the payload limit in the worst case (`frame::fits`). `frame::open` checks a whole frame once, and no frame it accepts makes decoding panic; the engine reads and writes frames through `wcol_engine_v2::reducer_v2::frames`.
- Every key is canonical bytes (numeric parts, then string parts), at most `Schema::max_key_bytes` long: a longer one fails decoding, so every group fits a frame of its own. String keys match the engine's merge under the same fragmentation, small arenas and spills as numeric keys.
- Every output partial carries the label `Config::limit` implies, stamped as the engine's reducer stamps it; inputs' labels are ignored, as the engine ignores them.
- COUNT(DISTINCT) (group, value) pairs are keyed by the group's canonical key, then the value's, and fold into the groups the engine's reducer outputs (its merge, then `distinct_counts_snapshot`), resident, spilled or ranked. Only a final pass folds, and folded output is stamped as the engine stamps it: no limit, offset 0.
- A ranked query outputs exactly the groups the engine's reducer keeps (the `offset + limit` with the highest count), resident or spilled, except that ties at the cutoff go to the smaller canonical key; nothing is cut when the engine cuts nothing.
- A spill run read back with a key too long for any group, a record whose check does not match, a record it ends partway through, or a record out of merge order (a block read from the wrong place) fails the job with `Error::CorruptRun` before that record is used.

## Working on this crate

- Work file by file. The user reviews and signs off each file; raise concerns before asking for sign-off, and re-request it when a signed-off file changes.
- Before changing behaviour, check that a test fails when the change is broken (break it on purpose, then restore it).
- Read-ahead (several outstanding operations) is deferred to phase 4.
- Commands, from this directory:
  - `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`
  - Native benchmark against the engine reducer: `cargo run --release --example bench --config 'profile.release.lto="fat"' --config 'profile.release.codegen-units=1' -- 4`
  - Wasm: `cargo +stable build --release --example wasm_mem --target wasm32-wasip1` (the pinned toolchain has no `wasm32-wasip1`), then run it under Node's WASI (V8, as in Workers) or `wasmtime -W max-memory-size=134217728 … oom`.
  - Unit tests as 32-bit Wasm: `CARGO_TARGET_WASM32_WASIP1_RUNNER=wasmtime cargo +stable test --lib --target wasm32-wasip1`
- Benchmarks on battery or in Low Power Mode run about half speed; a sleeping laptop stalls them.
