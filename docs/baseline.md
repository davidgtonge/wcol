# Baseline

> A dated record: the numbers are those of one commit in December 2026, and some of the commands have changed since. For what CI measures now, see [ci.md](ci.md) and [speed-gate.md](speed-gate.md).

Measured 2026-12-09 at `ac48a34` on `scanner-v2-integration`, after the crate moves (step 4 of
[the crate migration](diary/records/crate-layout-migration.md)). Steps 6 to 8 are each measured against these numbers, the
same way.

## How to measure

| What | Command | At `ac48a34` |
|---|---|---|
| Production lines | `npm run loc` | 37,983 |
| Rust tests | `npm run test:rust` | 774 pass, 3 ignored |
| Clippy | `cd rust && cargo clippy --workspace --all-targets --features wcol/native` | 27 warnings |
| Wasm size | `npm run build:node-wasm:gzip`, `npm run build:coordinator-wasm`, then `npm run build:node-wasm` | [below](#wasm) |
| TypeScript tests | `npm test`, after the Wasm builds | 157 pass, 1 skipped |
| Native answers, time and memory | `RUNS=3 npm run bench:native` | 33 of 33 match DuckDB, [below](#native-bench) |
| ClickBench on local Workers | `npm run clickbench:local`, then with `CLICKBENCH_OUTPUT=parquet` | [below](#clickbench-on-local-workers) |

The bench and ClickBench read `data/hits_subset_500k.parquet`. The DuckDB oracle on the full
hits file needs a memory limit: without one it has run a machine out of memory.

## Production lines

`scripts/loc.ts` walks each crate's module tree from its library and binary roots. A line counts
if it holds code; blank lines and comments do not.

Test code is:
- a file declared under `#[cfg(test)]`, and everything below it;
- an item under `#[cfg(test)]` in a production file;
- every file in `tests/`, `benches/` and `examples/`.

A `src/` file that no root reaches would be listed rather than counted; there are none.

| Crate | Production | Tests |
|---|---:|---:|
| wcol-exec | 10,749 | 6,529 |
| wcol-plan | 7,948 | 3,185 |
| wcol-parquet | 7,099 | 8,898 |
| wcol-aggregate | 5,254 | 8,209 |
| wcol-data | 2,855 | 1,038 |
| wcol-predicate | 1,754 | 1,031 |
| wcol | 1,494 | 4,841 |
| wcol-reducer-server | 798 | 37 |
| wcol-coordinator-wasm | 20 | 0 |
| wcol-node-wasm | 12 | 0 |
| **Total** | **37,983** | **33,768** |

Recounted with the same script:

| Commit | Production lines | Earlier count |
|---|---:|---:|
| `534b7d5`, where the layout started | 39,316 | 39,919 |
| `731bb12`, before the moves | 38,182 | 38,755 |
| `ac48a34` | 37,983 | 38,598 |

The earlier counts came from a scratchpad script that judged a file by its name. It counted some
test code as production:
- a file declared under `#[cfg(test)]` whose name does not say "test", unless it was listed by
  hand: `range_sort_order.rs`, the scan fixtures and the combiner's `testing.rs` were not;
- a `pub(super)` test module;
- a test function whose signature spans several lines.

## Wasm

| Build | Bytes | Gzipped | Budget (bytes / gzipped) |
|---|---:|---:|---:|
| Node | 884,715 | 347,100 | 1,380,000 / 501,000 |
| Node with gzip pages | 921,495 | 372,156 | 1,425,000 / 531,000 |
| Coordinator | 1,491,954 | 593,424 | none |

The node budgets have since been raised, with the user's approval on 2026-12-17, for regex's
engines in `REGEXP_REPLACE`: to 1,784,000 / 647,000, and 1,829,000 / 676,000 with gzip pages
(`scripts/build-split-wasm.mjs`).

ZSTD pages (libzstd, opt-in like gzip) were added on 2026-12-19, measured then:

| Build | Bytes | Gzipped | Budget (bytes / gzipped) |
|---|---:|---:|---:|
| Node | 1,520,239 | 568,852 | 1,784,000 / 647,000 |
| Node with gzip pages | 1,555,397 | 592,706 | 1,829,000 / 676,000 |
| Node with ZSTD pages | 1,624,326 | 604,299 | 1,912,000 / 690,000 |
| Node with gzip and ZSTD pages | 1,659,660 | 629,504 | 1,958,000 / 719,000 |

On 2026-12-23 the default's gzipped budget was raised to 655,000, with the user's approval: main
measured 646,400 on CI, before scans that stop at a `LIMIT` and grow their page room.

Later that day ZSTD pages went into every build, so the default took the budget of its ZSTD build,
1,912,000 / 690,000, and the gzip build 1,958,000 / 719,000. They were then raised to
1,960,000 / 740,000 and 2,006,000 / 769,000. On 2027-01-02 the gzipped ones became 750,000 and
779,000, for joins that look a small table up in the scan. The user approved each raise. The
coordinator, which runs the scan of a job of one, has ZSTD too. Built with nightly-2026-05-01, not the pinned toolchain:

| Build | Without ZSTD | With ZSTD |
|---|---:|---:|
| Node | 1,671,919 / 635,092 | 1,775,965 / 670,028 |
| Coordinator | 2,865,365 / 1,110,025 | 2,969,393 / 1,146,073 |

With the joins and decimals that main then had, CI measured the node at 1,842,605 / 692,138, over
its budget. Leaving out libzstd's second decoder, for long histories only, saves 3,911 gzipped.

## Native bench

Summed over all 33 queries:
- time: 477.7 ms;
- peak memory: 886,948,089 bytes (845.86 MiB);
- spilled: nothing.

The largest peak is Q23 at 108,217,659 bytes. Times are the bench's own figure over three runs, and
vary by about 10% between runs. Peak memory repeats byte for byte, so any change in it is real.

| Query | ms | Peak bytes |
|---|---:|---:|
| Q0 | 0.0 | 925 |
| Q1 | 2.7 | 6,126,882 |
| Q2 | 3.5 | 7,160,292 |
| Q3 | 2.0 | 7,629,860 |
| Q4 | 9.1 | 22,446,106 |
| Q5 | 7.4 | 9,152,586 |
| Q6 | 0.0 | 998 |
| Q7 | 1.8 | 6,045,098 |
| Q8 | 11.9 | 25,515,575 |
| Q9 | 20.6 | 45,529,388 |
| Q10 | 3.5 | 32,120,747 |
| Q11 | 4.0 | 33,224,562 |
| Q12 | 10.6 | 16,452,241 |
| Q13 | 16.6 | 41,512,832 |
| Q14 | 9.2 | 30,851,981 |
| Q15 | 7.4 | 21,446,816 |
| Q16 | 17.0 | 32,143,777 |
| Q19 | 0.6 | 1,938,946 |
| Q20 | 14.9 | 27,600,887 |
| Q23 | 147.7 | 108,217,659 |
| Q24 | 7.6 | 8,008,906 |
| Q25 | 7.3 | 4,367,561 |
| Q26 | 10.3 | 8,009,608 |
| Q29 | 1.6 | 22,999,968 |
| Q30 | 11.8 | 29,679,945 |
| Q31 | 16.1 | 37,398,877 |
| Q32 | 67.3 | 93,473,134 |
| Q33 | 37.9 | 51,412,098 |
| Q36 | 5.3 | 32,114,519 |
| Q37 | 11.4 | 55,758,242 |
| Q38 | 5.1 | 32,562,347 |
| Q40 | 2.8 | 18,571,455 |
| Q41 | 2.6 | 17,473,271 |

## ClickBench on local Workers

- **JSON:** 52 queries match DuckDB. Q18, Q35 and Q42 are unsupported. S10's answer is too large
  to compare.
- **Parquet:** 51 queries export. Q0 and Q6 are refused, because a footer-only answer has no
  Parquet export, and Q18, Q35 and Q42 are unsupported.

The Parquet run ends with `Error: ran 0` and exits 1. Its final check counts JSON comparisons, and
Parquet mode makes none.
