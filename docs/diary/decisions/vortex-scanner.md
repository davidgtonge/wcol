# A native Vortex scanner, in a crate of its own

> **Open:** `rust/wcol-vortex` reads the files of the frozen edition `core2026.08.1` by itself, with no `vortex-*` crate. Nothing of WCOL's depends on it yet.

## Hypothesis

A Vortex file is a directory of segments, described by FlatBuffers, whose arrays are a small number of encodings nested in each other. Reading it takes no execution engine, no compressor and no async runtime, only the layout on disk, so it can be a second sans-I/O source beside the Parquet scanner's and lend the same batches.

Which encodings to read was measured: [vortex-clickbench-encodings.md](../experiments/vortex-clickbench-encodings.md).

## What runs

The 5 layouts and 12 array encodings of that survey, `vortex.bool` and `vortex.varbin` (which the writer uses for booleans and binary values), and NULLs. Every column of the survey's sample of 1,000,000 rows reads as DuckDB reads it from Parquet, and so does every column of `hits`' first 500,000 rows written with columns that may be NULL. Of the compact writer's file, 13 columns read and 92 are refused, by `vortex.pco` or `vortex.zstd`. No query has run over a Vortex file: nothing is connected.

## Design

**Shared, as it is:** `wcol-data`'s batches (`WcolColumn`), errors and their classes; later `wcol-predicate`'s kernels and masks, and the reducers, which know nothing of files. **Not shared:** the footer, layouts and decoders. Parquet's path is not touched, and none of its code is copied.

**The interface** is the Parquet scanner's in small. `open` takes the file's last bytes, or says from where it needs them, and gives the columns, each a list of chunks with their segments. `Scanner::step` takes `Poll` or a finished read and answers `Read`, `Batch` (lent until the next step) or `Done`. The host does all I/O.

**Chunk boundaries** differ between columns, so a batch ends at the nearest of: the batch's row limit and the end of every planned column's current chunk. A column then has one data segment resident, and no value is copied to make up a batch. The writer's chunks are mostly multiples of 8,192 rows, so batches of that many or a divisor are rarely cut short.

**Memory** is one budget, `Config::memory_bytes`. A scan holds, per planned column, one data segment, and for a dictionary layout its dictionary's segment and the decoded dictionary; and the batch. The segments' sizes are in the footer, so a scan whose segments cannot fit is refused when it opens, naming the column. A dictionary or a batch's strings that would pass the budget fail before they are allocated. A segment is decoded by ranges of rows, never whole, so a chunk of a million rows costs no more than its segment and a batch. The first version does not read part of a segment: one larger than the budget is an error. Not counted are the numbers a decoder holds on its way (eight bytes a row of the batch for each level of an array) and the arrays' trees. Reading an array's tree from the segment's end and then only the buffer ranges a batch needs is possible for fixed-width encodings, and is not built.

**Malformed input is an error, never a panic.** Offsets and lengths are checked, trees are limited in depth and in nodes, as is one search of run ends or patches within another, and no allocation is sized by a number from the file without a bound from the budget or the batch.

**FlatBuffers are read by about a hundred lines of our own.** Five tables are read and none written. The `flatbuffers` crate would bring generated code for Vortex's schemas, to be kept in step, and its readers reach the bytes with `unsafe` behind a verifier. The protobuf metadata is read the same way.

**Dependencies:** `fastlanes` 0.8 (Apache-2.0, Rust 1.91, about 450 KB of source, with `const_for`, `num-traits`, `pastey` and `seq-macro`) for unpacking blocks of 1,024 integers, whose layout is its authors'. FSST and OnPair decoding are each a table lookup per code, written here, so neither of their crates is needed.

**The edition** is `core2026.08.1`. A file does not name one, so the reader goes by IDs: each layout, array and type that it does not read is refused by its ID.

## What connecting it would take

The crate is `publish = false` and no crate depends on it, so no build of `wcol` and no Wasm module holds any of it. To be a table of a query it needs:

1. **Publishing the crate.** `wcol-exec` is published, and a published crate cannot depend on an unpublished one, even behind a feature. That is the project owner's decision.
2. In `wcol-exec`: a `ScanInput::Vortex` program and an `Input::Vortex` beside `Input::Csv` (`tasks/scan/input.rs`), behind a `vortex` feature that no Wasm build turns on.
3. In `wcol-plan`: choosing the format by the file's name, as for CSV, and reading the footer for the columns, their types and splits of rows for scans to claim.
4. For speed: filters over encoded data (a dictionary's entries, a run's value), dictionary ids lent to the reducers as the Parquet scanner lends them, and zone maps to skip chunks.
