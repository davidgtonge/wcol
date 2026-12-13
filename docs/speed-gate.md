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

`scripts/speed-gate.ts` builds `native_bench` and runs 13 ClickBench queries on the committed
`data/hits_subset_500k.parquet`:
- Q4, Q8, Q9, Q13, Q16, Q31, Q32 and Q33, which spill;
- Q2, Q7, Q20, Q23 and Q37, which do not.

Every query runs on the single-thread executor, with the hints
`{"hashReducers":4,"targetGroupBytes":65536}`. With four reducers of 64 KiB tables, the eight
spilling queries spill on 500k rows, and Q13, Q16, Q32 and Q33 also merge runs before their last
pass. It compares each query's values with `scripts/speed-gate-baseline.json`.

## What it compares

| Value | From | Slack |
| --- | --- | --: |
| `peak_bytes`: engine memory at its peak | counted run | 1% |
| `allocations` | counted run | 3% |
| `reserved_peak_bytes`: the most the host reserved | timed run | 1% |
| `spilled_bytes`, `spill_runs`, `merged_bytes`, `spill_read_bytes` | timed run | 0 |
| `widenings` of a column of group states | timed run | 0 |
| `decompressed_bytes`, `materialized_bytes` by the scans | timed run | 0 |
| `key_bytes_built`, `keys_hashed` | timed run | 0 |
| `frame_bytes`: what combiners send to reducers | timed run | 0 |
| `host_copy_bytes`: the host's copies of reads and inputs | timed run | 0 |
| `instructions`: the whole process under `valgrind --tool=cachegrind` | one process a query | 3% |

- **What fails.** A value fails when it grows past its slack, or when the baseline lacks it. A
  smaller value passes, and the gate lists it.
- **Memory slack.** Memory has slack for changes of layout.
- **Exact counters.** Volumes and counts of work have none: they repeat exactly, so any growth
  is a change in what the engine does.
- **Instructions.** Each count covers one process: the footer read, planning, the counted run
  and the timed run.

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
- **Instructions are CI's.** They come from x86-64 with AVX2, where glibc and `memchr` choose their
  AVX2 code.
  - On arm64, or under qemu's x86 emulation, which has no AVX, the counts differ.
  - On every AVX2 host, valgrind shows the program one fixed Intel model, taking only F16C, RDRAND
    and RDSEED from the host. So GitHub's AMD and Intel runners should count alike; the first CI
    runs confirm it.

## What it catches

- **Spill:** more bytes or runs spilled, merged or read back.
- **Data moved:** more bytes decompressed, materialized, built into keys, sent in frames or
  copied by the host.
- **Memory:** more peak engine memory, more reserved, more allocations.
- **CPU work:** more instructions. For example, Q32's rank breaking ties by unpacking both keys
  again: every Q32 count is 1, so every comparison is a tie.

## What it does not catch

- **Memory stalls and cache misses.** Cachegrind runs without its cache simulation. A change
  can run fewer instructions and still be slower, if it moves more memory or hits the cache
  less.
- **I/O.** That includes spill file latency and the I/O threads' overlap with work.
- **Threading.** That includes contention, idle workers, scheduling and lock waits. The gate
  runs one thread.
- **Scale.** Full hits holds 100M rows, with tables of millions of groups. Budgets are not
  tested: the gate sets no `--memory`, so no growth is refused.
- **arm64.** Instructions are counted on x86-64. NEON paths are not counted.

Wall-clock time stays a manual A/B on a quiet machine:
- `scripts/native-ab.ts` on full hits, under the bench lock;
- one round per budget.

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
  - `rust/rust-toolchain.toml`;
  - the runner image's valgrind or glibc.
