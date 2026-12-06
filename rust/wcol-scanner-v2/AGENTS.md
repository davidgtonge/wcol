# Scanner v2: agent guidelines

These apply to `rust/wcol-scanner-v2` on top of the repository's `AGENTS.md`. The plan, its
phases and its decisions are in `docs/scanner-v2-plan.md` at the repository root.

## Rust coding principles

- **Minimize code.** Prefer fewer lines, types, dependencies and abstractions. Remove unnecessary indirection.
- **Centralize ownership, decentralize computation.** State has one clear owner (the `Scanner`). Functions operate on narrowly borrowed portions of that state.
- **Separate state from behaviour.** Prefer plain structs, enums and functions over stateful objects.
- **Make state explicit.** Keep configuration, authoritative state, derived state and workspace apart. Avoid hidden mutable state.
- **Make invalid states unrepresentable.** Use enums for encodings, codecs, physical types and a column's lifecycle (dictionary, data page, between pages, done) rather than flags and optional fields.
- **Write allocation-free kernels.** Decoders take borrowed input and caller-provided output and scratch buffers. Allocate only when the scanner is built, never inside `step` or a hot loop.
- **One memory budget for the scan.** Every buffer comes from `Config`, `bytes_for` is their exact sum, and a page or dictionary larger than the budget fails with an error naming the column and row group. Never per-column caps that multiply.
- **Reuse memory.** Prefer bounded, contiguous buffers. Make capacity, valid lengths and data lifetimes explicit.
- **Use Sans-I/O.** Keep decoding independent of networking, storage, clocks and async runtimes. Reads are `Action`s; their completions come back as `Event`s.
- **Make progress explicit.** Decoding suspends and resumes across page and read boundaries without losing or duplicating rows. Several reads may be in flight, up to an explicit window, each with its own operation id and buffer; stale and duplicate completions are ignored, and a failed read is terminal.
- **Keep the read window and decode memory apart.** Bytes in flight and bytes held for decoding are separate limits.
- **Separate orchestration from computation.** The state machine (`lib.rs`) coordinates; kernels (levels, encodings, codecs, pages, the scheduler) compute. Use ordinary function calls for internal operations.
- **One implementation per concept.** One level decoder, one encoding table, one page path. No per-value callbacks beside a bulk path.
- **Avoid speculative abstractions.** Introduce traits, generics and wrappers only when they solve a concrete problem.
- **Prefer safe Rust.** The library is `#![forbid(unsafe_code)]`. Introduce `unsafe` only for a demonstrated, measured benefit, with its invariants documented.
- **Measure performance.** Benchmark throughput, allocations and peak memory before optimizing, and compare before and after under the same conditions, against the baseline in `docs/baseline.md`.
- **Test invariants.** Verify correctness across batch sizes, page and read boundaries, read order, buffer reuse, capacity limits and malformed input.

## Invariants the tests enforce

- Every column of every test file decodes to exactly what the current engine scanner decodes (the oracle in `tests/oracle`), and the oracle agrees with DuckDB's cached answers on the hits subset.
- Page by page (`tests/page_check.rs`): every column of every test file, its pages fed in pieces of random sizes and read in reads of random sizes through small string buffers, matches the engine row by row; so do the fixtures with their pages rewritten as compressed V2 pages and RLE booleans, forms the files lack.
- Every compressed page decompresses to exactly the engine's bytes, whole and in pieces of random sizes (`tests/codec_check.rs`); small pages of each codec do so cut at every byte, tiny gzip pages at every level cut twice anywhere, and cut short anywhere are errors; and Snappy's short literals and copies, moved in pieces of 16 or 8 bytes or with their pattern doubled, never run past a page: at every page length up to 40, and for copies of every offset up to 40 and every length meeting the page's end (the codec's unit tests).
- One column alone (`tests/column_check.rs`): bad chunks are errors (rows, bytes, truncation, dictionary order, memory). No byte is asked for twice: one byte at a time, a column asks for every byte of its chunk once, in order. A page header longer than the header buffer is an error however its bytes arrive, and one exactly as long is not. Dictionaries fit a budget of exactly what the rule charges them, and not one byte less.
- The scanner, driven by a simulated host (`tests/sim.rs`) that completes reads late, out of order, twice and stale, fails reads at random, and gives row groups in random units, sometimes late, with reads small enough that pages and headers straddle them: synthetic files of several row groups (some of no rows) of many pages, V1 and V2, every encoding, NULLs and dictionary fallbacks, their footers listing chunks' encodings as writers differ (not at all, data pages' only, every page's, or with `encoding_stats`), scanned in any row group order with some columns not planned, decode by the batch rule to the values they were written from, and the engine agrees on the same bytes; every column of every test file matches the engine. A failed read ends the scan in `Failed`, said again at every later step. Test files cut short, footer intact, end in rows or an error, never a panic or a hang, and so does a footer giving a row group a row more or fewer than its pages hold: an error naming the row group. A test that scans fails if it hangs; so does every test that reads a column alone or checks allocation (`tests/support`'s watchdog). The scanner asks for row groups as soon as it has room and nothing left to read, even with rows left to decode. Settings that cannot work, and row groups given beyond the room asked for, none, not in the file, or after the end, are errors. A planned column v2 cannot decode, or one of its chunks, is an error naming it before anything is allocated, and the other columns can still be planned. A footer saying a chunk's pages hold only dictionary ids, when some hold values that are not empty, is `ValueTooLong` naming its column and row group; one saying a column's pages hold no ids, when some do, is `UndeclaredIds` naming it and the first row group read that has them. Numeric columns are given as dictionary ids in batches that start on ids, and in values otherwise. A batch's columns are in the engine's shapes: numbers widened as they are decoded (booleans, INT32 and INT64 to `i64`; FLOAT and DOUBLE to `f64`), byte arrays as `rows + 1` offsets from 0 into exactly the batch's bytes, each slice of the batch's rows (`Batch::column`).
- A batch is lent until the next step, and `Scanner::lent` gives it again, unchanged, however much host work comes between (a read's buffer filled early, in `tests/sim.rs`); after a step that lent no batch, or a failed scan, it gives none.
- The string buffer splits among the columns that claim it, back to back and covering all of it, even for shares too large to multiply: a share no larger than an equal part first gets all of its size, and the rest goes to every share in proportion to its size (`lib.rs` unit tests). So a short column beside a long one, in a scan sized by `footer_budgets`, still holds its values (`tests/sim.rs`).
- Budgets sized from the footer alone hold the row group that needs the most, row groups of no rows aside, with DELTA_BYTE_ARRAY doubled only where the type allows it and dictionaries charged as the budget charges them, saturating rather than overflowing; their columns are checked as a scan's are (`lib.rs` unit tests).
- A batch of numbers begun on dictionary ids that reaches a page of values goes on in values, the ids read so far resolved in place, and ids pages in a batch of values are resolved as they are read; read whole or in batches of any size, a chunk decodes to its values (`tests/column_check.rs`).
- gzip chunks decode exactly with the `gzip` feature, and without it are refused when a scan opens (`tests/gzip_feature.rs`, run in both builds).
- Decoding pages allocates nothing, from header through the page arena to rows, with pages moving as the arena compacts. A scanner allocates exactly `bytes_for` when built, and nothing as it steps, over every fixture column and synthetic files whose pages move and whose batches are cut short (`tests/no_alloc.rs`).
- Pages in the arena keep their bytes through every move, and a page fails to fit exactly when it and the other columns' pages exceed the arena (the arena's unit tests).
- Reads are scheduled by pure rules (`schedule.rs` unit tests): reads run on into adjacent unread chunks within the gap allowed and the read size; reads other than for the queue's head leave at most `ahead` buffers holding nothing it needs; a buffer is freed once its read bytes are taken; stale and duplicate completions change nothing; a head that would wait forever drops the latest read, moving back only the cursors of chunks it held. Model scans over random layouts, windows and completion orders always finish, with every byte from where a column has taken its chunk to its cursor held in a buffer at every step.
- Every test file's footer reads as the engine plans it: the same columns, column types, row groups, rows and chunk ranges (`tests/footer_check.rs`). Damaged footers are errors, or footers that still keep every promise `footer::read` makes; never panics.
- Malformed input is an error, never a panic: truncation at every byte, corrupt headers, runs, lengths and checksums (the kernels' unit tests).

Later phases add their own here, as they are built and tested.

## Working on this crate

- Work file by file. The user reviews and signs off each file; raise concerns before asking for sign-off, and re-request it when a signed-off file changes.
- Before changing behaviour, check that a test fails when the change is broken (break it on purpose, then restore it).
- Test data: `tests/fixtures/*.parquet` and `data/hits_subset_500k.parquet` at the repository root. Decode one column at a time, so that no test holds a whole decoded file.
- Never run DuckDB on the full hits file without asking first: it once took down the machine. On the subset, cap its memory and cache its answers in the tests.
- Commands, from this directory (a member of the `rust/` workspace, whose `target/` is `../target`):
  - `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`
  - Without gzip, as the engine's default build has it: `cargo test --no-default-features` and `cargo clippy --no-default-features --all-targets -- -D warnings`
  - Baseline benchmark of the current scanner: `cargo run --release --example baseline` (the workspace's release profile: fat LTO, one codegen unit)
  - The scanner against it (`scan`), and under simulated read latency (`latency`): the same command with that example's name.
  - Memory as Wasm: `cargo +stable build --release --example wasm_memory --target wasm32-wasip1`, then `wasmtime --dir=<repository root> ../target/wasm32-wasip1/release/examples/wasm_memory.wasm`.
- Benchmarks on battery or in Low Power Mode run about half speed, and their times swing too much to compare; a sleeping laptop stalls them.
