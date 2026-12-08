# wcol-predicate: agent guidelines

These apply to `rust/wcol-predicate` on top of the repository's `AGENTS.md`.

## SIMD

SIMD kernels must be pure computational functions operating on borrowed input and caller-owned output. Use nightly `core::simd` rather than architecture-specific intrinsics. Preserve scalar reference implementations. Dispatch outside hot loops. Produce packed masks directly. Do not allocate, introduce intermediate Boolean arrays or duplicate predicate semantics. Choose vector widths through measurement.

- The fundamental operation is typed values → packed selection bits (`u32`), not a Boolean array.
- Scalar functions (`*_scalar`) are the correctness reference. SIMD must be bit-identical.
- `simd` is not a default feature. Enable a kernel by default only after it beats scalar on the Criterion matrix in `benches/predicates.rs`.
- Workspace toolchain stays `1.94.0`. SIMD builds use **nightly-2026-05-01** (`rustc 1.97.0-nightly`). Do not change `rust/rust-toolchain.toml` for this crate.
- No architecture-specific intrinsics, external SIMD crates, or `unsafe` in these kernels.
- Choose vector widths through measurement (`benches/predicates.rs` `i32_width`). Direct-load kernels take PLAIN little-endian bytes, not an intermediate `i32` buffer.
- Computational model: scalar is `value → bool`, SIMD is `block → packed mask`, RLE is `run → mask range`, dictionary is `encoded id → acceptance lookup`. All four AND into the same selection bitmap. Do not force a common intermediate format.
- Every predicate is evaluated against every relevant logical row before a batch is published. Unsupported pages evaluate the predicate on that page's materialized values immediately.

## Commands

From `rust/`:

- `cargo test -p wcol-predicate`
- `cargo +nightly-2026-05-01 test -p wcol-predicate --features simd`
- `cargo bench -p wcol-predicate --bench predicates`
- `cargo +nightly-2026-05-01 bench -p wcol-predicate --features simd --bench predicates`
