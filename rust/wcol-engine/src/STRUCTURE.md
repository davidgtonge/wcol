# `wcol-engine` source layout

The columnar execution engine. SQL parsing and planning live in `wcol-plan`; this crate runs owned IR, the wire programs the planner emits (node and coordinator fragments, WCS1 byte streams) and host I/O. The public modules are declared in [`lib.rs`](lib.rs).

## How the pieces connect

```text
wcol-plan (outside this crate)
    │  physical plan + fragments
    ▼
program/          fragment wire formats, ingest groups; to_ir.rs → ir/
    ▼
exec/             operator I/O, row and projection streams, Wasm FFI
    ▼
ops/              filter, project, exchange, sort, top-k, k-means
    │  the conjunction filter in ops/query/batch/
    ▼
stream/           OwnedWcolBatch, WCS1 framing
    ▲
formats/parquet/  Parquet column chunks → WCOL batches, and Parquet sinks (no query logic)

spill.rs          the reducer's spill run wire (runs of groups in R2)
```

In production the TypeScript host ([`src/runtime/host/stream-pool.ts`](../../../src/runtime/host/stream-pool.ts)) calls the `wcs_sp_*` exports in [`wcol-engine-v2/src/ffi.rs`](../../wcol-engine-v2/src/ffi.rs). They drive a `StreamPoolSession` ([`wcol-engine-v2/src/stream_pool.rs`](../../wcol-engine-v2/src/stream_pool.rs), up to 128 input and 128 output ports), which runs one task's v2 operator: a scan task, a reducer, a finaliser or the Parquet concat's page copy. This crate supplies their parts, which `wcol-engine-v2` reaches only through [`for_v2.rs`](for_v2.rs): program wire formats and IR, the scanner's footer and claims, row streams and Parquet sinks, batches, and the spill run wire.

## Where to look

| For | Look in |
|---|---|
| Errors and the FFI last-error slot | [`error.rs`](error.rs) |
| Engine IR (columns, predicates, aggregates, sort keys) | [`ir/mod.rs`](ir/mod.rs) |
| Node and coordinator fragment wire formats | [`program/fragment.rs`](program/fragment.rs), [`program/coordinator.rs`](program/coordinator.rs), [`program/codec.rs`](program/codec.rs) |
| Byte-stream operator programs, ingest groups | [`program/stream_program.rs`](program/stream_program.rs), [`program/ingest.rs`](program/ingest.rs) |
| Row ids for late reads | [`program/row_id.rs`](program/row_id.rs) |
| Fragment → IR | [`program/to_ir.rs`](program/to_ir.rs) |
| Stream-pool ports and its Wasm exports (crate `wcol-engine-v2`) | [`stream_pool.rs`](../../wcol-engine-v2/src/stream_pool.rs), [`ffi.rs`](../../wcol-engine-v2/src/ffi.rs) |
| What `wcol-engine-v2` may use of this crate | [`for_v2.rs`](for_v2.rs) |
| Other Wasm exports | [`exec/runtime/ffi.rs`](exec/runtime/ffi.rs) |
| Parquet footer, decode and scans | [`formats/parquet/schema.rs`](formats/parquet/schema.rs), [`formats/parquet/batch_decode.rs`](formats/parquet/batch_decode.rs), [`formats/parquet/numeric_scan.rs`](formats/parquet/numeric_scan.rs) |
| Parquet output: encoder, `partitionBy`; the concat's page-copy program (run by `wcol-engine-v2`'s [`page_copy.rs`](../../wcol-engine-v2/src/page_copy.rs)) | [`formats/parquet/encode.rs`](formats/parquet/encode.rs), [`formats/parquet/partitioned.rs`](formats/parquet/partitioned.rs), [`program/page_copy.rs`](program/page_copy.rs) |
| Operators | [`ops/`](ops/mod.rs): [`filter.rs`](ops/filter.rs), [`project.rs`](ops/project.rs), [`limit.rs`](ops/limit.rs), [`sort/`](ops/sort/mod.rs), [`topk.rs`](ops/topk.rs) |
| Hash and range exchange | [`ops/exchange/`](ops/exchange/mod.rs) |
| The conjunction filter (`BatchFilter`) and spill counters | [`ops/query/batch/`](ops/query/batch/mod.rs) |
| Aggregate validation, float keys, HLL | [`ops/query/mod.rs`](ops/query/mod.rs), [`ops/query/float_key.rs`](ops/query/float_key.rs), [`ops/query/hll.rs`](ops/query/hll.rs) |
| Iterative kernels (k-means) | [`ops/iterative.rs`](ops/iterative.rs), [`ops/iterative/`](ops/iterative/resident.rs) |
| Batches and selection masks | [`stream/batch/`](stream/batch/mod.rs) |
| WCS1 frames | [`stream/wcs.rs`](stream/wcs.rs) |
| The reducer's spill run wire | [`spill.rs`](spill.rs) |
