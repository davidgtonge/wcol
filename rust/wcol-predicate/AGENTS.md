# wcol-predicate: agent guidelines

These apply to `rust/wcol-predicate` on top of the repository's `AGENTS.md`.

## Kernels

Kernels must be pure computational functions operating on borrowed input and caller-owned output. Dispatch outside hot loops. Produce packed masks directly. Do not allocate, introduce intermediate Boolean arrays or duplicate predicate semantics.

- The fundamental operation is typed values → packed selection bits (`u32`), not a Boolean array.
- No architecture-specific intrinsics, external SIMD crates, or `unsafe` in these kernels.
- Direct-load kernels take PLAIN little-endian bytes, not an intermediate `i32` buffer.
- Computational model: PLAIN is `value → bool`, RLE is `run → mask range`, dictionary is `encoded id → acceptance lookup`. All three AND into the same selection bitmap. Do not force a common intermediate format.
- Every predicate is evaluated against every relevant logical row before a batch is published. Unsupported pages evaluate the predicate on that page's materialized values immediately.

## Commands

From `rust/`:

- `cargo test -p wcol-predicate`
- `cargo bench -p wcol-predicate --bench predicates`
