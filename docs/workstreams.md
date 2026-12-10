# Workstreams after the simplification

The engine is one engine now (`docs/crate-layout.md`), so its parts can be worked on apart. This
is the brief every workstream agent shares: the rules, who owns which files, the order, and the
baseline to measure against. `AGENTS.md` applies in full.

## The baseline

Local `main` after round one (A to F) and round two's B, D and G (steps 1 to 4) merged (2026-12-10), not pushed.

| Measure | Value |
| --- | --- |
| Production Rust (`npm run loc`) | 38,564 lines (38,095 after round one; 37,154 before the workstreams) |
| Rust tests (`cargo test --workspace --features wcol/native`) | 811 pass |
| `npm run lint:rust` (fmt and clippy, warnings denied) | passes |
| `npm test` | 152 pass, 1 skipped |
| Node Wasm (`node scripts/build-split-wasm.mjs node`) | 881,990 bytes, 346,728 gzipped (D's top-k adds 13,129; B takes 1,524) |
| Native bench, 500k subset, one thread | 424 ms; DuckDB 272 ms (1.56 times) |
| Native bench, 2M subset, one thread | 1,840 ms; DuckDB 1,213 ms (1.52 times) |
| Scaling, 2M subset (`npm run bench:scaling`) | WCOL 1.92 times at 4 threads, 1.71 at 8; DuckDB 2.21 and 2.88 |
| Full hits, 100M rows, 4 threads, 2 GiB budget (G) | 33/33 run in 181 s of query time; 37.5 GiB spilled; 573 MiB peak resident; answers match DuckDB's cached ones (Q24 by a tie, below) |

The two one-thread bench rows are round one's, on a quiet machine, as sums of per-query medians
of three runs. After B, D and G, at load 9 to 12, they measured 533 against 345 ms (500k) and
2,380 against 1,544 ms (2M), 1.54 times both; 2M's peaks summed over the 33 queries fell from
2,284 to 2,119 MiB, its largest from 306 to 298 MiB. On 2M, plans
that run hash reducers take 1.85 times DuckDB's time, and the others 0.96 times. An earlier 2M
run (4,093 against 3,534 ms) was taken at load average 19, which slowed DuckDB's threads more
than WCOL's one: compare against these figures, not that one.

## Rules

- Prefer deleting code to adding it. No new execution paths, engines or generic frameworks.
- Borrow input, own retained state, write directly into the destination.
- Kernels stay sans-I/O and testable on their own.
- Hold each fact and each execution cursor in one place.
- Measure before and after: bytes copied (the bench's copy counters), lines, allocations, peak
  memory and time. Report them with your commits.
- A small slowdown is acceptable when the simplification justifies it: say so, with numbers.
- Every supported query still matches DuckDB, natively and on local Workers.
- A change in another agent's files: stop, and put the request in your report. The
  coordinating session passes it on.

## The pipe contract comes first

`docs/native-host.md` §4 is the contract, with decisions 3 and 4, approved with stages 0 to 3 on
2026-12-06:

- each edge has two buffers, moved and never copied by the host, through
  Free → Writing → Published → Reading → Free;
- end of stream travels behind the data;
- four Rust-only stream pool calls move them;
- the scheduler knows which tasks can run and never touches frame bytes.

A built it, and it is on `main`. Its hand-over (the four calls, the edge size rule, and the
buffer cycle in `run_native`) is in `docs/native-host.md` §4 and stage 1.

## The copies to remove

| # | Where | Status |
| --- | --- | --- |
| 1 | Scan reads: the host's read copied into the scanner's read buffer | done natively (A); Workers still copy through `complete_read` |
| 2 | Frame input: a port's input slot copied into the reducer's or finaliser's stream buffer | done (A, and B's frame cutting): nothing is carried |
| 3 | Reducer output: encoded in the reducer's frame workspace, then copied into the port slot | done (B) |
| 4 | Row egress: kept rows from an owned batch into a `Vec` per frame, then into the slot | done (B) |
| 5 | Row ingress: each frame's payload into a `Vec`, then into an owned batch | done (B) |
| 6 | Finaliser merge: every final group's frame held as a `Vec` | done (D) |
| 7 | JSON output: row frames the coordinator decoded again | done for roots on the coordinator's slot (D); a row graph with two scans still places its root on a node |

Frames are cut to their edge's slot (B), so every slot holds whole frames, and a reducer's
output edge holds at least one widest group (F). Plain INT32, FLOAT and
boolean values are still widened to 64 bits; that starts at row-frame encoding
(`wcol-data/src/projection.rs`), so the row codec's readers keep `i64` and `f64`. Filter-first
page loading (C) is on `main`.

## Round two: towards 100M rows (2026-12-10)

The milestone is 100 million rows or more on the threaded native host, under a fixed memory
budget, with spill to disk. Today the native host reads the whole file into memory, keeps spill
runs and sink output in memory, keeps finished tasks' sessions until the graph ends, and checks
only the floors tasks open with. Measure against `main` at the commit that adds this section.

| Workstream | Agent | Owns | Task |
| --- | --- | --- | --- |
| Native performance | F | `scripts/native-scaling.ts`, `scripts/native-bench.ts`, `docs/native-host.md` | Measure only, on a fixed baseline: F's branch after its document update, with no other round-two work merged. 1, 2, 4, 8 and 10 threads (all cores) on 500k, 2M, 2M with 62 row groups and the 6M `hits_subset`; allocations per task dispatch. No engine changes. |
| Native storage and memory | G | `rust/wcol/src/run_native/`, `rust/wcol/src/bin/native_*.rs`, `rust/wcol-exec/src/tasks/reduce/spill.rs`, `rust/wcol-exec/src/transport/port_budget.rs` | In order: scans read from the file into their own buffers (no whole-file read); spill runs go to temporary files; sink output streams to its destination; a finished task's memory is released when it ends; then memory grants (stage 6, `docs/native-host.md` §6). |
| Finaliser | D | `rust/wcol-exec/src/tasks/finalise/` | Final groups stream into top-k, projection and output: `ORDER BY … LIMIT k` keeps only the winning rows rather than building, sorting and copying every group (`FinalValues::take`). Ordering and type promotion unchanged. |
| Scanner | C | `rust/wcol-scanner-v2/`, `rust/wcol-exec/src/tasks/scan/`, `rust/wcol-data/src/projection.rs`, the combiner's column readers | Physical widths: INT32, FLOAT and boolean values stay narrow through scans and kernels, widened once where row frames are encoded. Then what filter-first decoding still decodes before the filter, and the combine scans' edge floor (above 64 scans with two approximate distinct sketches). |
| Frames and simplification | B | `rust/wcol-aggregate/src/stream.rs`, `rust/wcol-data/src/wcs_frame.rs`, `rust/wcol-data/src/wcs_row_stream/`, the dictionary bookkeeping in `rust/wcol-exec/src/kernels/sort/` | One set of framing primitives for the aggregate stream and WCS frames; carry storage only for a split frame, so none natively (today every reducer input reserves one, 8 MiB at 128 inputs); egress column views built once per frame and reused; dictionary entries dropped when their scope ends. |

- The reducer's reassembly buffers are memory, but they live in the file B rewrites, so B removes
  them. G's grants then count what is left.
- The scheduler's wake vector per dispatch: F measures its allocations; G changes it only if
  that measurement justifies it. No other scheduler changes until a measurement needs one.
- **Merged:** D (`22aa7a5`), G's steps 1 to 4 (`53ddf03`) and B (`f18364c`). G's step 5, grants,
  and D's stale finaliser floors are next.
- **Ties at a LIMIT.** The oracle breaks ties by every output column, assuming WCOL keeps the
  smallest output values among tied rows. WCOL's row sort keeps input order among equal keys
  (`kernels/sort/mod.rs`), so when ties straddle the cut, which rows come back can depend on
  which scan arrives first. On full hits, Q24 (`ORDER BY EventTime LIMIT 10`) keeps 6 of 8
  tied rows that differ from DuckDB's 6. Undecided: break ties by output columns in WCOL, or
  have the oracle accept any rows of the tied group.
- Not this round: the multiprocess host (after F's measurements); JSON at the root for row
  graphs with two scans; Workers' copy of scan reads.
- **The milestone's data:** ClickBench's full `hits.parquet`, downloaded on 2026-12-10 (path
  below): 99,997,497 rows in 226 row groups of 151,669 to 819,200 rows, 14.8 GB, written by
  parquet-cpp 1.5.1 with PLAIN_DICTIONARY pages (the subsets were rewritten by DuckDB, so their
  pages differ). Run WCOL on it only once scans read from the file: today's whole-file read
  would hold 14.8 GB in memory. Checking it against DuckDB needs the user's yes.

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

- Data is untracked, so it is not in your worktree. Read it from these, and never write there:
  - `/Users/addmaple/sites/dtonge/wcol-phase6/data/hits_subset_500k.parquet` (5 row groups);
  - `/Users/addmaple/sites/dtonge/wcol/data/hits_subset_2m.parquet` (17 row groups);
  - `/Users/addmaple/sites/dtonge/wcol-phase6/data/hits_subset_2m_rg32k.parquet` (the same 2M
    rows in 62 row groups);
  - `/Users/addmaple/sites/dtonge/wcol/data/hits_subset.parquet` (6M rows, 49 row groups);
  - `/Users/addmaple/sites/dtonge/wcol-phase6/data/hits-full/hits.parquet` (full hits, 100M rows;
    see round two before using it).
- `node_modules` is untracked too. For npm scripts, link it:
  `ln -s /Users/addmaple/sites/dtonge/wcol-phase6/node_modules node_modules`.
- Never run the DuckDB oracle on the full hits dataset without asking the user: it has crashed
  this machine. The subsets above are fine; on the 6M one, cap DuckDB's memory
  (`ORACLE_MEMORY=4GB`).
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
