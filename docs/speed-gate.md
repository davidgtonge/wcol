# Speed gate

CI's `speed-gate` job checks the engine's work, not its wall-clock time.

Wall-clock time cannot gate CI:
- GitHub-hosted runners vary 10–20% from run to run.
- On the Mac, other work shares the machine, and it sleeps on battery.

So the job counts work that repeats exactly, and fails when any count grows past its slack:

```text
npm run gate:speed -- --instructions      # CI
npm run gate:speed                        # counters only, on any machine
```

It runs on Node 22.18 or later, which runs TypeScript without `tsx`, so the job needs no `npm ci`.

`scripts/speed-gate.ts` builds `native_bench` and runs 13 ClickBench queries on the committed
`data/hits_subset_500k.parquet`:
- Q4, Q8, Q9, Q13, Q16, Q31, Q32 and Q33, which spill;
- Q2, Q7, Q20, Q23 and Q37, which do not.

Every query runs on the single-thread executor, with the hints
`{"hashReducers":4,"targetGroupBytes":65536}`. With four reducers of 64 KiB tables, the eight
spilling queries spill on 500k rows.

Two more run on the native host's default memory path, named `Q32 shared` and `A3 shared`: the
hints `{"hashReducers":4}` and `--memory 33554432` (32 MiB). With no `targetGroupBytes`, the
host sizes each reducer's table to its share of the budget, with room for a move
([native host](native-host.md), section 6). Q32's floors and the host's structures take 23 MB
of the 32 MiB, so its reducers grow to their shares, spill and rebuild; A3's sketches widen its
reducers' states as they grow. The gate counts their grants and refusals: no growth within a
share may be refused.

Three joins of the sample to itself run on that path too, with no hints and 40 MiB: `inner join`,
`left join` and `semi join`. ClickBench has no join, so their SQL is in the script. The first
pairs a few rows with all of the sample's, the second holds texts, and the third has a condition
beside its key. The last two spill.

It compares each query's values with `scripts/speed-gate-baseline.json`.

## What it compares

| Value | From | Slack |
| --- | --- | --: |
| `peak_bytes`: engine memory at its peak | counted run | 1% |
| `allocations` | counted run | 3% |
| `reserved_peak_bytes`: the most the host reserved | timed run | 1% |
| `grants`, `refusals` of a growth by the host | timed run | 0 |
| `spilled_bytes`, `spill_runs`, `partitions_rebuilt`, `spill_read_bytes` | timed run | 0 |
| `widenings` of a column of group states | timed run | 0 |
| `decompressed_bytes`, `materialized_bytes` by the scans | timed run | 0 |
| `key_bytes_built`, `keys_hashed` | timed run | 0 |
| `frame_bytes`: what combiners send to reducers | timed run | 0 |
| `host_copy_bytes`: the host's copies of reads and inputs | timed run | 0 |
| `instructions`: the whole process under `valgrind --tool=cachegrind --vex-guest-chase=no` | one process a query | 1%, Q16 1.5% |

- **What fails.** A value fails when it grows past its slack, or when the baseline lacks it. A
  smaller value passes, and the gate lists it.
- **Memory slack.** Memory has slack for changes of layout.
- **Exact counters.** Volumes and counts of work have none: they repeat exactly, so any growth
  is a change in what the engine does.
- **Instructions.** Each count covers one process, `native_bench --instructions`: one footer read
  and parse, the plan, and one run of the query. Their noise is far below 1%. At 3%, the rank
  regression below passed.

## Cost

On an M4, the counters took 1–3 s for the 13 planned queries, and cachegrind 44 s. CI's job also
builds `native_bench` in release, with its dependencies cached. The job runs beside `check`, so
it adds runner minutes, not waiting.

## Why it does not flake

- **Counters.** On the single-thread executor, all 3,147 fields of `native_bench`'s report that
  are not times matched exactly over three runs.
- **No threads.** With `--threads 1`, the spill counters still matched, but peak engine bytes
  varied by up to 23% (Q7) and allocations by about 0.4%. The I/O threads interleave with the
  worker, so the gate runs no threads.
- **Across machines.** macOS arm64, Linux arm64 and Linux x86-64 give the same volumes and
  counts of work. They differ only in:
  - peak bytes, by under 0.02%;
  - allocations, by up to 9, about 0.3%.

  Both are inside their slack, so the counters can be checked, and rewritten, on a Mac.
- **Instructions.** Cachegrind's counts repeat to about a millionth. For example, Q9 varied by
  about 1,000 instructions in 1.09 billion.
  - They count only what runs. When valgrind chases conditional branches, its default, it joins
    `a && b`'s two branches into one block if `b` cannot fault. Cachegrind then counts `b` even
    when `a` skips it. At 4844a11, a group held in a register instead of on the stack turned one
    such pair into a joined block, and Q7's count grew 1.9%. Its callgrind count, and its count
    without chasing, grew 0.01%.
- **Instructions are CI's.** They come from x86-64 with AVX2, where glibc and `memchr` choose their
  AVX2 code, and from a build for x86-64-v3 (`rust/.cargo/config.toml`).
  - On arm64 the counts differ, and an x86 emulator without AVX2 cannot run the build.
  - On every AVX2 host, valgrind shows the program one fixed Intel model, taking only F16C, RDRAND
    and RDSEED from the host. So GitHub's AMD and Intel runners should count alike; the first CI
    runs confirm it.
- **They do not hang on the caller's environment.** mimalloc and glibc read every variable as a
  process starts, and a pull request's job has more of them than main's. So the process under
  cachegrind gets `PATH` and the two variables below, and nothing else.

## How memory is kept out of the instructions

What a query's memory costs in instructions must not hang on where the allocator finds it. Three
settings see to that. They apply to the process under cachegrind only: the counters come from
runs as users have them.

- **Every zeroed allocation is cleared** (`alloc_track::clear_zeroed`). On its own, mimalloc
  clears one only if its memory was used before, since fresh memory from the OS is zero already.
  Which it hands out hangs on where every earlier allocation lies, down to the smallest. PR 663
  only took code out, and Q37 went from 24.8 to 53.0 million instructions, all of it in glibc's
  `memset`. Main did the same on arm64 when the query was given a longer name: +21%, and with one
  run in place of two still +44% at another length. Cleared always, `memset` ran the same number
  of instructions at every length. So a query pays for each zeroed buffer it asks for, and one
  that asks for more than it needs shows.
- **mimalloc gives no memory back to the OS** (`MIMALLOC_PURGE_DELAY=-1`). It does so by the
  clock. Two runs of one build differed by up to 0.6% on Q37, and by 0.01% without it.
- **`memset` never uses `rep stosb`** (`GLIBC_TUNABLES`). Cachegrind counts that as an instruction
  a byte, so clearing would be most of Q37's count, and a change in its work would sit within
  the slack.

What an earlier allocation moves can still show as up to about 0.1% of the smallest queries (Q7,
Q37): mimalloc's own bookkeeping. Q16 has a second level, 1.27% up: of 102 runs
with much the same engine, 98 counted about 463.4 million and 4 about 469.3. Its slack of 1.5% lets
both pass.

To see where a count moved, compare the two runs by function. Each run's log lists, in a group
under each query, the functions that ran at least 0.5% of its instructions. For the rest, its
`speed-gate` artifact holds `speed-gate-cachegrind/<query>.out`; run
`cg_annotate --threshold=0 --auto=no` on the same query's file from both runs and compare the
totals of each function. A difference that sits in `memset` and the `mi_` functions, with the
engine's own functions unchanged, is memory asked for: more of it, or more often. A difference
in a function of the engine is work.

## What it catches

- **Spill:** more bytes or runs spilled, merged or read back.
- **Data moved:** more bytes decompressed, materialized, built into keys, sent in frames or
  copied by the host.
- **Memory:** more peak engine memory, more reserved, more allocations.
- **CPU work:** more instructions.

Two deliberate regressions were tried on 2026-12-13, at `compact-table` 7c23bfb. The instruction
counts here are arm64's.

- **Tables counted at twice their bytes** (`target_bytes` in `wcol-exec`'s reducer config). The
  tables plan half the groups. 21 values failed, on Mac and Linux alike:
  - spill runs doubled: Q4 and Q8 from 8 to 20, Q31 from 24 to 48, Q32 from 197 to 397;
  - spilled bytes grew 25% on Q4, Q8 and Q9;
  - Q32's peak memory grew 69%;
  - allocations grew 4–35%.

  Instructions grew at most 0.6%: on 500k rows, spill costs little CPU. Only the counters catch
  it.
- **59265c4 reverted, so rank ties unpack both keys again.** Every Q32 count is 1, so every
  comparison is a tie. Instructions grew 2.72% on Q32 and 1.72% on Q31, and both failed.
  - The revert also cut Q4, Q8 and Q9 by 3–4%. 59265c4's `Fixed::unpack` costs those queries
    instructions, at least on arm64.

## What it does not catch

- **Memory stalls and cache misses.** Cachegrind runs without its cache simulation. A change
  can run fewer instructions and still be slower, if it moves more memory or hits the cache
  less.
- **I/O.** That includes spill file latency and the I/O threads' overlap with work.
- **Threading.** That includes contention, idle workers, scheduling and lock waits. The gate
  runs one thread.
- **Scale.** Full hits holds 100M rows, with tables of millions of groups. Only the two shared
  cases and the joins run within a budget, and one budget each.
- **arm64.** Instructions are counted on x86-64. NEON paths are not counted.

Wall-clock time stays a manual A/B on a quiet machine:
- `scripts/native-ab.ts` on full hits, under the bench lock;
- one round per budget.

Other CI jobs cover some of this, gating answers but never speed ([CI](ci.md)): `answers`
checks the native host's answers threaded, spilling and on arm64, and the `full hits` bench
times WCOL against DuckDB on 100M rows on both architectures.

## When a value moves

- **A meant change.** If a value grows and the growth is meant, rewrite the baseline in a commit
  of its own, reviewed with the change. Its diff shows which values moved and by how much.
- **Counters.** `npm run gate:speed -- --update` rewrites the counters on any machine, and keeps
  the baseline's instruction counts.
- **Instructions.** Take `data/speed-gate.json` from the CI run's `speed-gate` artifact, and
  commit it as `scripts/speed-gate-baseline.json`. Every run writes that file, in the baseline's
  form.
- **Smaller values.** Rewrite the baseline when values shrink too. Otherwise a later regression
  can grow back into the room they left, and still pass.
- **Rewrite the whole baseline** when any of these change:
  - the script's queries, hints or counters;
  - `rust/rust-toolchain.toml`, or the target CPU in `rust/.cargo/config.toml`;
  - the runner image's valgrind or glibc;
  - the `mimalloc` crate, whose code every allocation runs.
