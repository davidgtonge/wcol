# Workstreams after the simplification

The engine is one engine now (`docs/crate-layout.md`), so its parts can be worked on apart. This
is the brief every workstream agent shares: the rules, who owns which files, the order, and the
baseline to measure against. `AGENTS.md` applies in full.

## The baseline

Local `main` after round four's merges and F's revert, pushed to origin as `34b38e8` (2026-12-11), then round five's native table target, one-pass rank and kept last table. Rows below without a round-four figure were last measured after round three.

| Measure | Value |
| --- | --- |
| Production Rust (`npm run loc`) | 43,013 lines with the kept last table (42,964 with the one-pass rank; 42,917 with the native table target; 42,896 at `34b38e8`; 42,932 with F; 42,409 after round three with M's multiprocess host; 39,885 before it; 39,253 after round two; 38,095 after round one; 37,154 before the workstreams) |
| Rust tests (`cargo test --workspace --features wcol/native`) | 891 pass, 3 ignored (890 with the one-pass rank; 886 at `34b38e8`; 888 with F's two tests) |
| `npm run lint:rust` (fmt and clippy, warnings denied) | passes |
| `npm test` | 152 pass, 1 skipped |
| Node Wasm (`node scripts/build-split-wasm.mjs node`) | 905,159 bytes, 355,504 gzipped with the kept last table (903,606 and 354,862 with the one-pass rank; 901,253 and 353,799 at `34b38e8`; 901,856 with F; 899,377 after round three; 903,385 before B's and D's second items; 908,651 after round two; 880,506 before C's widths) |
| Native bench, 500k subset, one thread | 407 ms; DuckDB 277 ms (1.47 times), load 3.0; peaks summed 649 MiB |
| Native bench, 2M subset, one thread | 1,917 ms; DuckDB 1,465 ms (1.31 times; DuckDB ran 1,258 at round two's close, so compare WCOL's own times), load 3.0; peaks summed 1,910 MiB, largest 293 |
| Scaling (`npm run bench:scaling`, G, load under 2.5) | At 10 threads, 6M: WCOL 1,708 ms, 3.72 times one thread (2.30 before round two); DuckDB 1,148 ms, 3.73. 2M with 62 row groups: 583 ms, 3.19 times (1.94); DuckDB 496 ms, 2.76. `docs/native-host.md` stage 4 |
| Full hits, 100M rows, 4 threads, 2 GiB budget (G) | 33/33 run; 37.5 GiB spilled; 620 MiB peak resident; 764 grants; answers match DuckDB's cached ones (Q24 by a tie, below) |
| 6M subset at a 256 MiB budget (G) | 33/33 run and match with grants (23 without) |
| Full hits against DuckDB 1.3.2, both at 2 GiB and 4 threads, planner defaults (2026-12-10, load 2 to 5.5) | 33/33 in both; WCOL 55.3 s, DuckDB 25.3 s; WCOL spilled on 14 queries (28.1 GiB written), DuckDB on 3 (6.9 GiB peak temporary files); largest resident 2,281 and 2,750 MiB. Q32 and Q33 are half of WCOL's time. Driver: one process per engine and query, killed past 6 GiB resident |
| The same, remeasured alike (S, `scripts/native-vs-duckdb.ts`) | WCOL writes 3.9 times DuckDB's spill bytes and holds 2.5 times its peak temporary bytes. WCOL's resident over 2 GiB was freed allocator pages kept between runs; with every allocation counted (G), its engine memory peaks at 2,036 of 2,048 MiB and its footprint at 1,903 MiB |
| Full hits after round four, 2 GiB, 4 threads, restarted machine (2026-12-11) | 43.9 s against 60.7 s for `5c78e11` in the same rotated rounds (below); 15,283 MiB spilled, 1,106 refusals; DuckDB not rerun |

Timings are sums of per-query medians of three runs, timed with allocation counting off;
peaks come from one counted run. At one thread a task opens when it first runs, after earlier
tasks have released their memory, so peaks summed fell when G's parallel open merged. On 2M, plans that run hash reducers take
about 1.85 times DuckDB's time, and the others under 1 time.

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
| 1 | Scan reads: the host's read copied into the scanner's read buffer | done natively (A) and on Workers (B, `079ffbc`); one copy from the JS heap into Wasm memory stays |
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
budget, with spill to disk. When the round began, the native host read the whole file into memory, kept spill
runs and sink output in memory, kept finished tasks' sessions until the graph ended, and checked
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
- **Merged:** B (`f18364c`); C (`ab76304`); D (`22aa7a5`, floors `159cdec`); F (`2a3ff56`); G
  (steps 1 to 4 `53ddf03`, grants `9db18fa`, parallel open and timing `09df54e`). G now owns
  the two bench scripts.
- **Merged in round three (2026-12-11):** D's ties (`affb75a`), B's copies and cleanup (`0928673`),
  G's accounting and footprint (`d552324`), S's spill counters and driver (`e256318`), F's reducer
  counts (`e69376e`); H's table counters (`1923a57`). Local ClickBench in Parquet mode now exits 0 when every query exports (`51dc717`); it
  had always exited 1. Then M's multiprocess host (`1c62c44`), B's planner footers, scan views and
  one comparator (`bd3f051`), and D's top-k buffers, `FinalValues` sort and one `column_id`
  (`18bb2c0`): allocations on the 500k bench fall from 298,172 to 148,668.
- **Left from round two's findings:**
  - each open takes about 2.7 times as long when ten run at once, with counting off too;
    unexplained (G);
  - a scan reserves for the file's largest row group, with each page bounded by its whole
    uncompressed column chunk: 35 to 54 MiB a scan on 6M (G; C's code);
  - grants: merge fan-in is not built, and early grants can leave later reducers short in a
    small pool (Q32 and Q33 at 256 MiB);
  - Q24 to Q26 allocate per row on the top-k path (F);
  - a page decompresses whole when its chunk keeps any row, and the subsets have one page a
    chunk, so Q23's read-back is bound by decompression (C): smaller pages or page indexes;
  - a top-k scan that fits in one pass by reading ahead less is still planned with a late
    second pass (C; the planner's).
- **Ties at a LIMIT.** WCOL's row sort keeps input order among equal keys
  (`kernels/sort/mod.rs`), so when ties straddled the cut, which rows came back depended on
  which scan arrived first: on full hits, Q24 (`ORDER BY EventTime LIMIT 10`) kept 6 of 8 tied
  rows that differed from DuckDB's 6. Decided and built (D): after a LIMIT's ORDER BY keys,
  rows compare by every result column in select order, ascending, NULLs last, as the oracle
  orders them (`sql_parser::break_ties_at_limit`). Row top-k and the finalizer's GROUP BY top-k
  sort by them, and reducers that rank a count cut the groups tied at their threshold in the
  same order, resident or spilled (`limit-and-rank.md`). Q24 now matches DuckDB's rows. **One
  path still differs: a late read** (`late_rows`, Q23's shape: a wide `SELECT` whose printed
  columns are read back by row id) picks its rows by the query's own ORDER BY keys alone, so
  when rows tie on those keys at the cut, which of them come back still depends on scan order
  and can differ from DuckDB's. Breaking those ties in the pick would read every printed column,
  the pass a late read exists to avoid. Handling it (part 3 of D's tie design) is held.
- Not this round: the multiprocess host (after F's measurements); JSON at the root for row
  graphs with two scans; Workers' copy of scan reads.
- **The milestone's data:** ClickBench's full `hits.parquet`, downloaded on 2026-12-10 (path
  below): 99,997,497 rows in 226 row groups of 151,669 to 819,200 rows, 14.8 GB, written by
  parquet-cpp 1.5.1 with PLAIN_DICTIONARY pages (the subsets were rewritten by DuckDB, so their
  pages differ). Scans read it from the file (G); WCOL never holds it whole. Checking it against DuckDB needs the user's yes.

## Round three: hash aggregation at parity (2026-12-10)

The target is DuckDB parity on native hash aggregation under the same memory budget, keeping
WCOL's architecture. The baseline is full hits at 2 GiB and 4 threads with planner defaults:
WCOL 55.3 s, DuckDB 25.3 s (above). Scaling is no longer the gap; hash aggregation and spill
are. Measure against `main` at the commit that adds this section.

The hash-table, spill and partitioning workstreams measure and report first. A change to a
production algorithm follows a report the coordinating session has taken to the user.

| Workstream | Agent | Owns | Task |
| --- | --- | --- | --- |
| Hash-table memory | H (new) | `wcol-aggregate/src/table.rs`, `key.rs`, `heap.rs`, `combine/`: counters only until reported | Allocated and live bytes per unique group, by table and by query, on 6M and full hits; where they go (slots, keys, aggregate states, growth slack). |
| Spill amplification | S (new) | counters in `wcol-aggregate/src/spill.rs`, `wcol-exec/src/tasks/reduce/spill.rs` and `run_native/spill.rs`; the full-hits comparison as `scripts/native-vs-duckdb.ts` | First make spill comparable: each engine's peak temporary bytes by the same method, and bytes written by both. Then bytes written per unique group, merge passes, and how often a row is serialized. |
| Partitioning | F | measurement only: the scripts it adds, planner hints | Reducer counts 4, 8, 16, 32 and 64 at 4 threads, on 6M and full hits at 2 GiB: time, engine and resident peaks, spill, grants held against table occupancy over time. |
| Memory accounting and merge grants | G | `rust/wcol/src/run_native/`, `native_bench.rs`, the bench scripts; the reducer's merge sizing once D's part 2 is merged | Count every engine-owned allocation in the budget (page-copy reads in flight, host queues). Report allocator overhead and resident memory apart from engine memory. Grants for spill-merge fan-in. |
| Multiprocess host | M (new) | a new module beside `run_native` and its bin | Several processes, each with several worker threads, placed by the plan; the existing pipes within a process, ordinary bounded IPC between processes. No changes to kernels or task programs. Shared memory only if measured worth it. |
| Copies and cleanup | B | `wcol-data/`, Workers' scan-read path (copy 1 above), kernels other than `kernels/topk.rs` | The last copies, temporary allocations on hot paths outside `wcol-aggregate` and `run_native`, and redundant code; node Wasm size where it costs nothing. |
| Ties at a LIMIT | D | `sql_parser/plan.rs`, `kernels/topk.rs`; for part 2 `rank.rs`, `spill.rs`, `lib.rs`'s `Limit`, `builders.rs` | Parts 1 and 2 of D's design. Part 3, the late read, is held by the user. |

Measurement found (2026-12-11) that the reducer count is not the lever: no fixed count beats
the default 128 on full hits, and the best count per query closes 21% of the gap to DuckDB.
At 128 reducers, floors hold about 9.25 MiB per reducer of run and merge buffers used only when
spilling, 1.2 GiB of the 2 GiB, and 97% of spill bytes come from reducers refused growth. The
user approved two changes:

- **G: spill buffers reserved when first needed,** with merge fan-in by grant. The floor keeps
  the least spill capacity that guarantees progress; larger blocks and wider merges are
  granted, and a refusal means smaller blocks and more passes, never a failed run. Design to
  the coordinating session first; edits to `wcol-aggregate`'s `spill.rs` and `lib.rs` after
  D's part 2 and S's counters are on `main`.
- **H: table growth without macOS's slow `realloc` path** in `table.rs`'s `grow` (15 to 50 ms
  per grow; 4.3 s of the default's 50.2 s on full hits). No other layout change.

- **One timed run at a time.** Wrap every timed run in
  `flock /Users/addmaple/sites/dtonge/wcol-phase6/data/bench.lock …` and start it only at load
  under 3; record the load. Builds and tests take no lock.
- **DuckDB on full hits** only through the comparison driver: the same budget, 4 threads, one
  query per process, killed past 6 GiB resident. Never uncapped.
- **Disk:** stop a run if free disk falls under 20 GiB.
- **Two memory measures:** engine memory and process resident memory stay separate in every report.
- **Shared files:** S and D both touch `wcol-aggregate/src/spill.rs`; S's counters wait for D's
  part 2 to merge, or stay out of its rank pass.

## Round four: do less work (2026-12-11)

The CTO's review of round three: the remaining gap is memory policy and unnecessary work, not
engine design. Spend this round making WCOL do less work, not making its kernels faster, and keep
the simplicity won so far: no general-purpose buffer pools, allocator frameworks or scheduling
abstractions, and one memory-grant mechanism for scans and reducers alike. Measure lazy spill
reservations before more work on aggregation kernels.

Memory principles:

- Every task has a guaranteed floor that lets it make progress.
- Memory above the floor goes to tasks by their actual demand.
- Memory no task is using stays available to tasks that can use it.
- Temporary peaks count.
- Spill is the fallback, not the default.

Fair grants (G's third commit, an equal cap per reducer) are not adopted: when the pool can fund
64 of 128 doublings, none is granted, and the memory sits idle. Grants stay first come, first
served. No partial table growth or other allocation policy until lazy spill reservations are
measured.

| Priority | Work | Agent | Files |
| --- | --- | --- | --- |
| 1 | The two accounting gaps: S10's rows finaliser holds more than its floor because its program does not carry its rows' width; a Q23 scan once went 384 bytes past its floor at 10 threads. Then the finished branches are merged | D (S10), G (Q23), coordinator | `tasks/finalise/`, the rows root program in `wcol-plan`; `run_native` |
| 2 | Lazy spill reservations (`f2c262b`, `b2d41a3`) measured against `main` without fair grants, and merged if they help | G | as in round three |
| 3 | Why Q33 spills more with more memory (6.8 to 7.6 GiB); then spill amplification and merge passes: a one-pass rank, the resident table merged in the final pass | S | `wcol-aggregate`'s `spill.rs`, `lib.rs`, `rank.rs`, after G's merge |
| 4 | Scan reservations: top-k scans keep the kept rows' values, not whole dictionaries; a floor for a typical row group plus a reserve for larger ones, granted through the reducers' pool, with a scan's progress guaranteed; pages and dictionaries sized from their headers; a smaller read window only after a timed comparison | C | `wcol-parquet`, `tasks/scan` (from B this round); the pool through G |
| 5 | Pair routing for `COUNT(DISTINCT)` (Q8, Q9): ordinary aggregates partitioned by the group, the distinct by (group, value), then one final group reduction. No new kernel | P (new) | `wcol-plan`'s physical plan |
| 6 | Task opens: stop writing zeros into reserved memory not yet used, in safe Rust (`forbid(unsafe_code)` stays; relaxed 2026-12-16 by the user: one private zeroed-allocation function in wcol-parquet may use unsafe, so a refusal is still an error) | F | measurement; C's and G's files by request |
| 7 | Multiprocess: count kernel socket buffers, reporting transport memory apart and in the total; review its lines for duplicated scheduling, task lifecycle and accounting; profile per-frame IPC cost before any shared memory | M | `run_procs`, `native_procs` |
| 8 | Continuous simplification: refill an owned batch in place (D's top-k request); then an audit of duplicated host logic (single-threaded, threaded, multiprocess, Workers), memory ownership and reservation state, allocations in computational loops, conversions between physical and wire values, and instrumentation that outgrows what it measures | B | `wcol-data`; the audit reports before it changes anything |

H finishes the growth fix's A/B and hands it over if it helps. Deferred: reusing a finished
task's buffers, and shared-memory IPC. Left alone: whole pages decompressed for few kept rows.

### Merged in round four

Every finished branch was merged into `main`, in this order: B's batch refill (`a7a321f`), D's
streaming finaliser and its frame in the floor (`2800947`), H's growth without `realloc`
(`37efb23`), M's transport memory and per-frame counters (`edff989`), G's lazy spill reservations
(`526e47a`), P's pair routing (`a85bd20`), and F's opens without zeroing (`3d7e752`), since
reverted. Every check passes on the result.

Measured alone, lazy spill cut spill on full hits from 28,060 to 15,357 MiB and refusals from
10,468 to 1,062, but took 87.1 s against 54.4 s, the extra time in growth that H's fix removes
(at 64 reducers, growth's reserve time 325 s to 2.4 s).

Timed together on a restarted machine (full hits, 2 GiB, 4 threads, six rounds with the builds'
order rotated, one process per query), the sums of per-query medians were 60.7 s for `5c78e11`,
44.6 s for main and 43.9 s for main without F: 0.72 of `5c78e11`'s time. In single rounds main
took 0.67 to 0.83 of it, most of that spread from `5c78e11`'s own 55 to 64 s. Spill fell from
28,807 to 15,283 MiB and refusals from 7,754 to 1,106. All 594 runs gave the same answers in
every build, and Q23 stayed within its floor in all 18 of its runs. F's change gained nothing:
main took 0.98 to 1.03 of main-without-F's time round by round, and Q2 ran 11% slower with it
(122 to 136 ms, its runs within 6% of each other). It is reverted. Open: Q23's uncounted temporary in a scan step (G), final values held for a sort grown by
grant (D), S's merge plan and one-pass rank, and B's 1,050 unused lines. Fair grants stay on
`claude/ws-g-fair-grants`. Each agent's report is in the coordinator's notes folder; their
bench reports are in `data/agent-reports/`.

## Round five: write less, read once (2026-12-11)

The CTO's review of round four: at 2 GiB WCOL takes 1.84 times DuckDB's time (45.7 against
24.8 s) and at 4 GiB 2.19 times (46.4 against 21.2 s), and the largest gap is spill volume, on
Q32 and Q33 most. Write less, read once, retain only what is needed. A narrow round: no
scheduler redesign, no shared-memory multiprocessing. Q4, Q8 and Q9 (exact distinct counts) and
a new profile of Q23 are a separate measurement.

| Priority | Work |
| --- | --- |
| 1 | One-pass rank: a spilled rank keeps each kept group's whole record, so its final runs are read once, not twice |
| 2 | Q32's 84-byte spill record broken down: keys, aggregate state, framing, anything only the resident table needs. No query-specific format |
| With 1 | Q32's thread use, profiled (below) |

The native table target (`reducer_target`): a native host's reducers share three quarters of
its budget, so a reducer's target is 16 MiB at 2 GiB with 128 reducers and 24 MiB at 4 GiB.
(Replaced on 2026-12-12 by each table's share of the pool, `docs/native-host.md` section 6.)
Against `34b38e8` at 4 GiB on all 33 queries (four alternating rounds), Q16 went from 3.4 to
2.0 s, Q9 from 3.1 to 2.6 s, and spill from 13,861 to 11,748 MiB. Q32 seemed 15% slower, but
one binary at 16 and 24 MiB in alternating pairs had 24 MiB faster in all three (medians 17.0
and 15.7 s), and 8, 16 and 24 MiB all take 15.4 to 16.0 s: Q32 writes 8.4 GB whatever its
tables. At 2 GiB only the five queries planned with 64 reducers change.

Q32 at 2 GiB: 62 s of worker time, 41 s of CPU, 0.4 s idle and 0.05 s waiting for the
scheduler's lock. A third of the workers' stack samples are in `pread` and `pwrite` on spill
files, so the workers wait on spill I/O, not on each other. A spilled reducer spills its last
table too before its final pass, so all 100M groups are written, 84 bytes each, and read twice.
DuckDB writes 3.5 GB at 2 GiB and 1.7 GB at 4 GiB, taking 5.2 and 3.5 s; WCOL takes 14 to 15 s
at both. Data: `data/q32-profile/`.

The one-pass rank: a spilled rank's heap holds its kept groups' run records, not just their
keys, and outputs them when the pass ends, so the final runs are read once. Pass B, `Cut` and
`admits` are gone. Every ranked query that spilled at 2 GiB read its runs exactly twice (Q13,
Q16, Q31, Q32, Q33: 14.3 GB read again). Against `99ac11b`, both built with the aligned layout,
all 33 queries at 2 GiB in three alternating rounds: 45.7 against 46.6 s, CPU 144.7 against
156.2 s, the same spill and answers in all 198 runs; Q13 0.81, Q16 0.93, Q31 0.95. Q32 reads
8.4 GB instead of 16.8, its final merge takes 9.9 s of thread time instead of 16.7 and its CPU
33 s instead of 41, but its time only falls from 15.1 to 14.4 s: the second read came mostly
from the page cache, and its workers still wait about 21 s in all on writing 8.4 GB and reading
it once. Q38 and Q41 still rank (252 and 681 KB, under the 1 MiB limit).

Q32's 84-byte spill record (`run.rs`): a 4-byte key length; the key, a 4-byte NULL mask and
WatchID and ClientIP at 8 bytes each (20); the row, 7 words (56): COUNT(*) 1, and SUM(IsRefresh)
and AVG(ResolutionWidth) 3 each, a count and an `i128`; and a 4-byte check. Nothing only the
resident table needs is written: no hashes, slots or offsets. The waste is encoding. Every word
takes 8 bytes, and Q32's are mostly 0, 1 or a few thousand: the two sums' high words are 0, and
three counts hold the same 1. The key length repeats what the key's own bytes give
(`Layout::len_of`). The check is per record, where a block could carry one. Other spilling
queries at 2 GiB: Q8 and Q9 40 bytes a pair (two canonical keys, 24, and a count), Q16 56 (UserID
and a SearchPhrase averaging about 24 bytes), Q13 93, Q33 197 (a URL averaging about 180).

Not yet decided: row words written as variable-length integers by aggregate state (counts and
integer sums as varints, floats as they are), and no key length. That is one record format for
every query, and would take Q32 from 84 to about 30 bytes, Q8 and Q9 from 40 to about 29 and
Q16 from 56 to about 45, and barely change Q33, whose URLs are the bytes. Frames from scans to
reducers carry the same 8-byte words (80 bytes a row for Q32, 8.0 GB), but they are the pipe
contract, and out of this round.

Decided instead (2026-12-12, with the compact table): a record is the stored key, without its
length where every key is one length, each state column at its run's width, and the check. A
run's header records its columns' kinds and widths once, and a merge rejects a run whose header
does not describe its columns. A table's run takes the table's widths; a pass's run, widths that
hold any sum of its inputs'. Q32: a 12-byte packed key and 4 bytes of states, 20 bytes a record.

The kept last table (2026-12-12): a reducer that has spilled no longer spills the groups still
resident when the streams end. The final pass sorts them and merges them from the table as its
newest input, so a reducer writes only what its table could not hold. Kept, the table holds its
bytes, and the passes that finish ask the pool for their merge blocks; refused, the table spills
as before and its bytes hold the blocks (`the_last_resident_groups_merge_from_memory_unless_their_blocks_are_refused`).
Against `d8134bd`, both built with the aligned layout, all 33 queries at 2 GiB in four
alternating rounds: 43.0 against 44.7 s (each round 0.95 to 0.97), the same CPU, spill 13,672
against 15,294 MiB, the same answers in all 264 runs and no swapping. Every spilling query wrote
less: Q16 0.68, Q31 0.70, Q13 0.87, Q8 0.89, Q9 0.91, Q32 0.92, Q33 0.95; Q33 took 0.89 of the
time, Q31 0.93, Q32 0.95. The pool refused no merge blocks. The saving is what the last table
happens to hold: Q32 wrote 91.5M of its 100M groups at both 2 and 4 GiB (7.7 GB), as at 4 GiB
each reducer spills three full 24 MiB tables and its last holds about 28% of one. Spilling only
part of a full table, keeping the rest of its hash range resident to the end, would make the
spill follow the excess over the budget whatever the sizes; not started. Data:
`data/q32-resident/`, `data/native-ab/2026-12-12T05-54-43-771Z`.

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
node scripts/build-split-wasm.mjs coordinator
```

```bash
cd rust && cargo build -p wcol-reducer-server
```

`tests/native-reducer.test.ts` spawns that binary; a stale one fails it with `fetch failed`.

`scripts/build-workers.ts` copies the coordinator Wasm but does not build it, so `npm test` and
local ClickBench run whatever planner was last built. Build it before them.

```bash
RUNS=3 npm run -s bench:native -- /Users/addmaple/sites/dtonge/wcol-phase6/data/hits_subset_500k.parquet
```

`npm test`, and `npm run -s clickbench:local` for both JSON and `CLICKBENCH_OUTPUT=parquet`,
when your change reaches the TypeScript host or Workers.
