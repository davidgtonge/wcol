# Streaming Sans-I/O Parquet scanner & large-page windowing

<!-- area: parquet-scan -->

> **Adopted** (scanner merged; large-page windowing deferred) · [scanner.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/scanner.md) · [columns.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/columns.md) · [large-pages.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/large-pages.md) · [scan-task.md](https://github.com/davidgtonge/wcol/blob/main/docs/scan-task.md)

## Hypothesis

Decoupling Parquet decoding from I/O (native files, R2 range reads, browser blobs) into one Sans-I/O state machine (`wcol-parquet`) that streams pages into the compacting arena and yields borrowed column views should eliminate duplicated scanner paths and let every host share one memory-bounded scan task.

## What was tried & results

- Built `wcol-parquet` from scratch with a load queue that schedules column reads in batch order, handles dictionary-to-PLAIN page fallbacks mid-chunk, and emits borrowed `ColumnView` batches directly to predicate/expression evaluation and local combiners.
- Deleted the legacy ~8,800-line Parquet decoder (`wcol-engine/src/formats/parquet`) once `wcol-parquet` matched it across all ClickBench queries and ported DuckDB Parquet tests ([PR #22](https://github.com/davidgtonge/wcol/pull/22)).
- **Open design (`large-pages.md`, proposed):** Files written with single massive pages (> arena room) currently fail explicitly with `Problem::PageTooLarge`. A windowed streaming decoder is designed on paper for when external writers exceed the page arena.

## Decision

Standardised all hosts on `wcol-parquet` and the unified `ScanV2` task; kept large-page windowing as a documented future extension rather than adding complexity prematurely.
