# Workstreams after the simplification

The engine is one engine now (`docs/crate-layout.md`), so its parts can be worked on apart. This
is the brief every workstream agent shares: the rules, who owns which files, the order, and the
baseline to measure against. `AGENTS.md` applies in full.

## The baseline

Local `main` at the commit that adds this file, cut after the lint baseline (`9ebcebf`), not
pushed.

| Measure | Value |
| --- | --- |
| Production Rust (`npm run loc`) | 37,154 lines |
| Rust tests (`cargo test --workspace --features wcol/native`) | 775 pass |
| `npm run lint:rust` (fmt and clippy, warnings denied) | passes |
| `npm test` | 153 pass, 1 skipped |
| Node Wasm (`node scripts/build-split-wasm.mjs node`) | 875,279 bytes, 344,433 gzipped |
| Native bench, 500k subset, one thread | 479 ms; DuckDB 278 ms |
| Native bench, 2M subset, one thread | 4,093 ms; DuckDB 3,534 ms (one run on a busy machine) |

On 2M, plans that run hash reducers take 1.38 times DuckDB's time, and the others 0.73 times.

## Rules

- Prefer deleting code to adding it. No new execution paths, engines or generic frameworks.
- Borrow input, own retained state, write directly into the destination.
- Kernels stay sans-I/O and testable on their own.
- Hold each fact and each execution cursor in one place.
- Measure before and after: bytes copied (the bench's copy counters), lines, allocations, peak
  memory and time. Report them with your commits.
- A small slowdown is acceptable when the simplification justifies it: say so, with numbers.
- Every supported query still matches DuckDB, natively and on local Workers.

## The pipe contract comes first

`docs/native-host.md` §4 is the contract, with decisions 3 and 4, approved with stages 0 to 3 on
2026-12-06:

- each edge has two buffers, moved and never copied by the host, through
  Free → Writing → Published → Reading → Free;
- end of stream travels behind the data;
- four Rust-only stream pool calls move them;
- the scheduler knows which tasks can run and never touches frame bytes.

Workstream A builds it. Until A's work is on `main`, nobody else changes the stream pool's port
API (`wcol-exec/src/transport/stream_pool.rs`). B and F start from `main` once A has landed.

## The copies to remove

| # | Where | Today | Owner |
| --- | --- | --- | --- |
| 1 | Scan reads | the host's input ring is copied into the scanner's read buffer (`tasks/scan/source.rs`, `complete_read`) | A |
| 2 | Frame input | a port's input slot is copied into the reducer's or finaliser's stream buffer, then shifted (`stream_pool.rs`, `take_input`) | A |
| 3 | Reducer output | encoded in the reducer's frame workspace, then copied into the port slot (`Action::Output`) | B |
| 4 | Row egress | kept rows go from an owned batch into a `Vec` per frame (`encode_row_frame`, `encode_payload_frame`), then into the slot | B |
| 5 | Row ingress | each frame's payload into a `Vec`, then into an owned batch (`RowBatchWcsIngress`) | B |
| 6 | Finaliser merge | every final group's frame held as a `Vec` until the reducer ends (`tasks/finalise/task.rs`, `keep_partials`) | D |
| 7 | JSON output | the finaliser encodes row frames that the coordinator decodes again (`tasks/finalise/json.rs`) | D |

Beyond the copies: pages are decompressed for rows the filter drops, plain INT32, FLOAT and
boolean values are widened to 64 bits, and `size_scan` still reserves a dictionary copy that
combine scans no longer make. These belong to C.

## Who owns what

| Agent | Owns | Delivers | Starts |
| --- | --- | --- | --- |
| A, pipe contract | `wcol-exec/src/transport/`, `wcol/src/run_native/`, the reducer's input path (the reduce task's and `wcol-aggregate`'s), the scanner's read-op functions (below), the TypeScript stream pool host (`src/runtime/host/stream-pool.ts`), `docs/native-host.md` | native-host stage 1's buffer cycle and four pool calls, so `run_native` moves buffers; copies 1 and 2; `native-host.md` brought up to date: today's crates in decision 8's placement, stage 1 done, decision 9's wait over now the old host is gone | now |
| B, serialization | the reducer's output path (the reduce task's and `wcol-aggregate`'s), the WCS row codec (`wcol-data/src/wcs_row_stream/`, egress and ingress) | copies 3, 4 and 5; frames cut to each edge's buffer size (native-host stage 5) | after A lands |
| C, scanner | `wcol-parquet`, `wcol-predicate`, `wcol-data` but its row codec (`wcs_row_stream/`), the scan task (`wcol-exec/src/tasks/scan/`) | filter-first page loading; plain values at their physical width; `size_scan` charging only what a scan copies | now |
| D, finaliser | `wcol-exec/src/tasks/finalise/`, the coordinator's JSON writer, `wcol-plan/src/plan/execution_graph/`, the TypeScript result path | copies 6 and 7 (a JSON root on the coordinator slot) | now |
| E, code quality | `wcol-plan` outside `execution_graph/` (not `wcol-aggregate`), `wcol-reducer-server`, the `wcol` crate outside `run_native/`, TypeScript outside A's and D's files, `scripts/` | dead machinery deleted, state with one owner, smaller public APIs, lines down; a dependency report (no `Cargo.lock` changes without asking) | now |
| F, native hosts | `wcol/src/run_native/` once A hands it over, a new native host command | threaded executor (stage 2), planning (stage 3), the scaling benchmark (stage 4), then a multiprocess host on the same contract | after A lands |

- Copy 1 needs both sides of a read. A may change the scanner's read-op functions
  (`read_buffer`, `complete_read`, `complete_read_at` in `scan/source.rs` and
  `scan/program/scanner.rs`) so the host writes each read in place; C leaves those functions
  alone and owns the rest of those files.
- C's physical widths reach the row codec. Change its readers as little as the new widths
  need, and say in your report what B should know.
- A change in another agent's files: stop, and put the request in your report. The
  coordinating session passes it on.

## Working

- Work in your own worktree and branch. Commit one area at a time; end each message with the
  `Co-Authored-By` line the session gives you. Never push, and never merge into `main`: the
  coordinating session merges.
- Build in your worktree's own `rust/target`, never a shared one: the bench and the Wasm build
  run binaries from fixed paths there, which another agent's build would overwrite. Keep it
  small, because the disk is shared:

  ```bash
  export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=line-tables-only
  ```

  If free space (`df -h /System/Volumes/Data`) falls under 15 GB, stop and report it rather
  than deleting anything.

- Data is untracked, so it is not in your worktree. Read it from
  `/Users/addmaple/sites/dtonge/wcol-phase6/data/hits_subset_500k.parquet` and
  `/Users/addmaple/sites/dtonge/wcol/data/hits_subset_2m.parquet`, and never write there.
- `node_modules` is untracked too. For npm scripts, link it:
  `ln -s /Users/addmaple/sites/dtonge/wcol-phase6/node_modules node_modules`.
- Never run the DuckDB oracle on the full hits dataset without asking the user: it has crashed
  this machine. The 500k and 2M subsets are fine.
- Leave `docs/article.md` and `docs/explainers/` alone.
- Format with `rustfmt --edition 2021 <files>`, run from the repository root.
- Timings are noisy while other agents build. Prefer counters that do not vary (bytes copied,
  allocations, peaks, lines). Compare times only between two binaries run in alternating
  rounds, built with the same aligned layout:
  `RUSTFLAGS="-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=5"`.

## Checks before each commit

```bash
cd rust && cargo test -q --workspace --features wcol/native --offline --no-fail-fast
```

```bash
npm run -s lint:rust
```

```bash
cd rust && cargo check -p wcol-node-wasm --features gzip -p wcol-coordinator-wasm --target wasm32-unknown-unknown
```

```bash
node scripts/build-split-wasm.mjs node
```

```bash
RUNS=3 npm run -s bench:native -- /Users/addmaple/sites/dtonge/wcol-phase6/data/hits_subset_500k.parquet
```

`npm test`, and `npm run -s clickbench:local` for both JSON and `CLICKBENCH_OUTPUT=parquet`,
when your change reaches the TypeScript host or Workers.
