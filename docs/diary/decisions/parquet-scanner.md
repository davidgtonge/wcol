# Streaming Sans-I/O Parquet scanner & large-page windowing

<!-- area: parquet-scan -->

> **Adopted** (scanner merged; large-page windowing deferred) · [scanner.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/scanner.md) · [columns.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/columns.md) · [large-pages.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/large-pages.md) · [scan-task.md](https://github.com/davidgtonge/wcol/blob/main/docs/scan-task.md)

## Hypothesis

Decoupling Parquet decoding from I/O (native files, R2 range reads, browser blobs) into one Sans-I/O state machine (`wcol-parquet`) that streams pages into the compacting arena and yields borrowed column views should eliminate duplicated scanner paths and let every host share one memory-bounded scan task.

## What was tried & results

- Built `wcol-parquet` from scratch with a load queue that schedules column reads in batch order, handles dictionary-to-PLAIN page fallbacks mid-chunk, and emits borrowed `Batch<'a>` views directly to predicate/expression evaluation and local combiners.
- Deleted the engine's own Parquet decoder (`ParquetDecode`, `NumericScan`, its page cursor, dictionaries and the flate2/ruzstd codecs; about 9,000 lines) in [`c42108f1`](https://github.com/davidgtonge/wcol/commit/c42108f1), once it served only as the new scanner's test oracle; the scanner's tests now check whole-file decodes against goldens.
- **Open design (`large-pages.md`, proposed):** Files written with single massive pages (> arena room) currently fail explicitly with `Problem::PageTooLarge`. A windowed streaming decoder is designed on paper for when external writers exceed the page arena.

## Decision

Standardised all hosts on `wcol-parquet` and the unified `ScanV2` task; kept large-page windowing as a documented future extension rather than adding complexity prematurely.
