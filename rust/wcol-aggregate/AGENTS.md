# wcol-aggregate: agent guidelines

These apply to `rust/wcol-aggregate` on top of the repository's `AGENTS.md`.

## Rust coding principles

- **Minimize code.** Prefer fewer lines, types, dependencies and abstractions. Remove unnecessary indirection.
- **Centralize ownership, decentralize computation.** State has one clear owner (`Reducer`). Functions operate on narrowly borrowed portions of that state.
- **Separate state from behaviour.** Prefer plain structs, enums and functions over stateful objects.
- **Make state explicit.** Keep configuration (`Config`), authoritative state, derived state (`Dims`, the table index) and scratch (`Scratch`) apart. Scratch holds nothing a later step reads: a buffer that outlives a step belongs to its owner, and `tests/scratch.rs` fills the rest with garbage between steps. Avoid hidden mutable state.
- **Make invalid states unrepresentable.** Use enums for mutually exclusive lifecycle phases (`Phase`, `Then`) rather than combinations of flags and optional fields.
- **Write allocation-free kernels.** Accept borrowed inputs and caller-provided output and scratch buffers. Allocate only at provisioning boundaries (`Reducer::new`, growing a full part of the table, the first spill), never in a kernel or a hot loop.
- **Reuse memory.** Prefer bounded, contiguous buffers. Make capacity, valid lengths and data lifetimes explicit.
- **Use Sans-I/O.** Keep computation independent of networking, storage, clocks and async runtimes. External effects are `Action`s; their results come back as `Event`s.
- **Make progress explicit.** Long-running work must suspend and resume without losing or duplicating work. Exactly one operation is pending at a time, held by the phase that waits for it, and only `machine::advance` moves to another phase; stale and duplicate completions are ignored. `check.rs` checks what each phase owns after every step of a debug build; a new phase or wait needs its row in `machine.rs`'s table, its check there, and its events in `tests/events.rs`.
- **Separate orchestration from computation.** State machines (`machine.rs`, `spill.rs`) coordinate; kernels (`agg`, `table`, `frame`, `stream`) compute. A kernel takes its input, output and scratch buffers, never the config, the reducer's state (`state.rs`) or the statistics: `tests/architecture.test.ts` lists the kernel modules and checks it. Use ordinary function calls for internal operations.
- **Keep concurrency local.** Prefer parallel kernels on disjoint memory over shared mutable state.
- **Avoid speculative abstractions.** Introduce traits, generics and wrappers only when they solve a concrete problem.
- **Prefer safe Rust.** The library is `#![deny(unsafe_code)]`, with one exception: the prefetch hint `table::index::prefetch`. Introduce `unsafe` only for a demonstrated, measured benefit, with its invariants documented.
- **Measure performance.** Benchmark throughput, allocations and peak memory before optimizing, and compare before and after under the same conditions.
- **Test invariants.** Verify correctness across batch sizes, execution order, buffer reuse, capacity limits and suspension boundaries.

## Invariants the tests enforce

- A reducer never holds more than `Reducer::bytes_for(&config)`, however many times it spills: its table at the config's size, what it allocates to spill (`Reducer::spill_bytes`: its spill block, its read buffer, its LZ4 output and decode buffers and the LZ4 encoder's table, and its list of partition descriptors at its most), the spilled blocks it keeps in memory and their list (`Config::block_memory`), and the one old buffer a growing part holds beside its new one, bounded by arithmetic (each part grows from at most half its size; the index is freed before its new one is allocated). A partition is one descriptor, its newest segment; each segment's header links the one before. `Reducer::new` opens with less: a table of `start_groups`, and nothing to spill with. `step` allocates only to grow the part of the table that ran out, to about double and at most the config's size or, before the receiving reducer's first spill and in a rebuild, past it within `Config::block_memory` (`table_room`), the emptied table again at most at the config's size when the receiving reducer's first spill gives the blocks what it held past that size (`give_back`), the spill block, the LZ4 buffers and the partition list at the first spill, the LZ4 encoder's table for each block it writes (`lz4_flex` takes none from its caller; freed before the block is), a copy of each block it keeps in memory as the host grants their bytes, and the read buffer at the first rebuild.
- Every group is output exactly once, however its partition split: pair-hash partitioning never changes which partition outputs a group (`docs/partitioned-spill.md`).
- A reducer never holds more than its floor (`Reducer::floor_bytes`) and what the host granted, and, while it grows, the temporary bytes of that growth.
- A table that grows outputs the groups one opened at full size does. When no column of either widens, it also spills exactly where that one does: the same runs, spilled bytes and output bytes. A widening changes a column's bytes, and so where a block fills.
- Allocation is fallible: an oversized config returns `ConfigError::TooLarge` before allocating, and allocator refusal returns `ConfigError::OutOfMemory` from `new`, or fails the reducer with `Error::OutOfMemory` from `step`, after which nothing reads its table.
- Output matches the oracle's partial merge (`merge_partial_snapshots` in `tests/common/partials.rs`, the merge the old engine ran) under fragmentation, interleaving, tiny tables, spills, stale completions and I/O failures.
- A spill run counts only once sealed; the host sweeps runs when the task ends, and the reducer lists none; no run outlives the job.
- A held state (a sketch, or a text MIN or MAX's value) is its kind's encoding in its holder's arena (`arena.rs`), read and checked as its aggregate's kind in frames and runs; a text value past its schema's `Schema::max_text` fails with `AggError::TooLong` (`CombineError::TextTooLong` from a combiner, which says the limit), never cut, and `frame::open` rejects a frame of a longer one.
- Every encoded frame fits the payload limit in the worst case (`frame::fits`). `frame::open` checks a whole frame once, and no frame it accepts makes decoding panic; the reduce task reads and writes frames through `wcol_exec::tasks::reduce::frames`.
- Every key is stored as its schema's packing says (`Schema::packing`): its canonical bytes (numeric parts, then string parts), or, with no string part, those bytes packed to each field's proven width (`pack.rs`). Tables, spill blocks and frames all store that form, and a packed key unpacks to exactly the canonical key it packs. A canonical key is at most `Schema::max_key_bytes` long: a longer one fails decoding, so every group fits a frame of its own. String keys match the oracle's merge under the same fragmentation, small arenas and spills as numeric keys.
- Every output partial carries the label `Config::limit` implies, stamped as the oracle stamps it; inputs' labels are ignored, as the oracle ignores them.
- COUNT(DISTINCT) (group, value) pairs are keyed by the group's canonical key, then the value's, and fold into the groups the oracle outputs (its merge, then `distinct_counts_snapshot`), resident, spilled or ranked. Only a final pass folds, and folded output is stamped as the oracle stamps it: no limit, offset 0. A pair's count is never read: it counts once when its value is present, and a combiner of COUNT(DISTINCT)s alone sends 0.
- A ranked query outputs exactly the groups the oracle keeps (the `offset + limit` with the highest count), resident or spilled, except that ties at the cutoff go in the query's own tie order (`Limit::ties`), then to the smaller canonical key; nothing is cut when the oracle cuts nothing.
- A spill segment read back with a header that does not describe its columns, a block whose check does not match (checked on the bytes stored, before an LZ4 block is decoded), an LZ4 payload that does not decode to its length, a block longer than the read buffer or past its segment's end, a key too long for any group, or a block in another block's place (its check is bound to where it was written: a copy, or a read from the wrong offset) fails the job with `Error::CorruptRun` before any of that block's groups is used.

## Working on this crate

- Work file by file. The user reviews and signs off each file; raise concerns before asking for sign-off, and re-request it when a signed-off file changes.
- Before changing behaviour, check that a test fails when the change is broken (break it on purpose, then restore it).
- Read-ahead (several outstanding operations) is deferred to phase 4.
- Commands, from this directory:
  - `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`
  - Native benchmark: `cargo run --release --example bench --config 'profile.release.lto="fat"' --config 'profile.release.codegen-units=1' -- 4`
  - Wasm: `cargo +stable build --release --example wasm_mem --target wasm32-wasip1` (the pinned toolchain has no `wasm32-wasip1`), then run it under Node's WASI (V8, as in Workers) or `wasmtime -W max-memory-size=134217728 … oom`.
  - Unit tests as 32-bit Wasm, on Node's V8, as CI runs them: `cargo test --lib --target wasm32-wasip1` (first `rustup target add wasm32-wasip1`; Node 24 or later, as 22 crashes on x86-64)
- Benchmarks on battery or in Low Power Mode run about half speed; a sleeping laptop stalls them.
