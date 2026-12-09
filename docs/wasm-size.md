# Node Wasm size: where the bytes are

Measured 2026-12-08 at `af612f1` (branch `scanner-v2-integration`). No code was changed for this
note; the what-if numbers come from builds of scratch copies of the tree.

**The problem.** `npm run build:node-wasm` builds `wcol_node.wasm` at **1,818,620 bytes, 657,581
gzipped**, against a ceiling of 1,380,000 / 501,000. That is 438,620 bytes (32%) and 156,581
gzipped bytes (31%) over.

**Summary.**

1. **The Node Wasm links both hosts.** `Host::Engine` is still the planner's default
   (`wcol-plan/src/plan/host.rs`), so the stream pool keeps its `Driver::Graph` arm, and through it
   `GraphHost`, the engine's scanner, `BatchQuery`, the operators and their fetch stage. When that
   one arm cannot be built, the Wasm shrinks by **845,967 bytes / 303,155 gzipped**, to 972,645 /
   353,332, well under budget. Phase 6's steps 7 and 8 remove this code anyway.
2. **`opt-level = 3` roughly doubles the code.** The same tree at `opt-level = "s"` is 1,230,176 /
   491,735, under both ceilings, and at `"z"` it is 1,039,108 / 430,763. Inlining and duplicated
   generics make up most of the gap. How much speed this costs has not been measured.
3. **Within the binary, generics dominate.** 146 copies of `core::slice::sort` take 228 KB (12%),
   `drop_in_place` takes 127 KB, `GenericShunt` (`collect::<Result<…>>`) 58 KB and `BTreeMap`
   44 KB. Panic and format machinery is small (under 60 KB in total, and 42 KB of that is `Debug`
   impls).
4. **The overage arrived in four steps**, all v2-host work that was added beside the engine host:
   the v2 finaliser (+46 KB), the scan task's merge that linked scanner v2 into the node (+192 KB),
   combining in the scan task (+61 KB), and lent PLAIN strings with fused filters (+146 KB).
   The dependency tree is clean: no planner, no codecs, no stray features.

## Reproduce

All commands run from the repo root. Scratch output goes anywhere; `$S` below is a scratch
directory.

```bash
npm run build:node-wasm
```

This prints `{"bytes":1818620,"gzipped":657581}` and then fails the budget check. The release
profile has `strip = true`, so the shipped binary has no names. To keep names without touching the
shipped profile, build into a separate target directory with a `--config` override, then run the
same `wasm-opt` pass with `-g`:

```bash
cd rust && RUSTFLAGS='-C panic=abort -C target-feature=+simd128' CARGO_TARGET_DIR=$S/target cargo build -p wcol-node-wasm --target wasm32-unknown-unknown --release --offline --config 'profile.release.strip="none"'
```

```bash
wasm-opt -O3 -g --strip-producers --enable-simd --enable-bulk-memory --enable-multivalue --enable-nontrapping-float-to-int --enable-sign-ext $S/target/wasm32-unknown-unknown/release/wcol_node.wasm -o $S/named.wasm
```

```bash
twiggy top -n 100000 --format csv $S/named.wasm > $S/named-top.csv
```

`-g` makes `wasm-opt` inline a little less, so the named build has 1,789,790 bytes of code where the
shipped build has 1,743,336 (2.7% more). The tables below use the named build, without its
name and debug sections (1,865,828 bytes); scale by 0.975 to estimate shipped bytes. Without `-g`
and with `--strip-debug`, the same input gives the shipped binary to within 159 bytes.

Sections of the shipped binary (`wasm-objdump -h`): code 1,743,336 bytes in 1,103 functions,
data 72,149 bytes, and everything else 3 KB.

`attribute.py` and `moddiff.py` (in the appendix) charge each std generic instance to its nearest
non-std caller(s) (via `twiggy paths --format json`), and diff two builds by module:

```bash
python3 attribute.py $S/named.wasm $S/named-top.csv 1
```

```bash
python3 attribute.py $S/named.wasm $S/named-top.csv 3
```

The existing `npm run analyze:node-wasm` buckets only the top 400 items of a build that `wasm-opt`
has not seen, and leaves `core` generics unattributed. Use it to check the dependency tree and the
exports, not to rank code.

## By crate

Each crate's own functions, plus the std generic instances (sort, drop, iterator adapters, btree,
raw_vec, fmt) that it instantiates. Named build, 1,865,828 bytes:

| Crate | Bytes | Share | Own functions only |
|---|---:|---:|---:|
| `wcol_engine` | 977,811 | 52.4% | 700,986 |
| `wcol_engine_v2` | 285,263 | 15.3% | 184,412 |
| `wcol_scanner_v2` | 127,652 | 6.8% | 109,883 |
| FFI exports, function table (see below) | 123,701 | 6.6% | 31,000 |
| `wcol_reducer_v2` | 99,110 | 5.3% | 77,413 |
| data segments | 72,148 | 3.9% | 72,148 |
| `wcol_predicate` | 71,966 | 3.9% | 43,605 |
| `compact_parquet_thrift` | 40,901 | 2.2% | 40,820 |
| `hashbrown` | 37,188 | 2.0% | 35,179 |
| `xxhash_rust` | 15,333 | 0.8% | 15,333 |
| `dlmalloc` | 7,907 | 0.4% | 7,897 |
| `memchr` | 6,370 | 0.3% | 5,924 |

Unattributed, `core` is 469,624 bytes and `alloc` 69,131. The "FFI exports" row is the `wcs_*`
entry points, into which LTO inlined `StreamPoolSession::open_graph` (`wcs_sp_open_graph` alone is
15 KB) and the pool's drop (`wcs_sp_close`). It also holds the `drop_in_place` and `Debug`
instances that are reached only through the indirect-call table (vtables), which have no static
caller to charge.

## By module

The same attribution, at three path segments (named build). The **old host** column marks code
reachable only through `Driver::Graph`.

| Module | Bytes | Old host |
|---|---:|:---:|
| `wcol_engine::ops::query` (`BatchQuery`: the engine's hash aggregation, its spill and finish) | 250,102 | mostly¹ |
| `wcol_engine::formats::parquet` | 181,448 | partly² |
| `wcol_engine::exec::graph_host` | 112,162 | yes |
| `wcol_engine_v2::stream_pool` | 101,451 | partly³ |
| `wcol_engine::exec::colocated_plan` (`open_fragment_graph`) | 52,534 | yes |
| `wcol_engine_v2::scan_task::source` (`ParquetScanV2`) | 43,730 | |
| `wcol_scanner_v2` (top level: `Scanner::step` and others) | 42,758 | |
| `wcol_scanner_v2::column` (`ChunkReader::fill` is 35 KB alone) | 39,468 | |
| `wcol_predicate::compile` | 36,554 | |
| `wcol_engine_v2::scan_task::combine` | 36,507 | |
| `wcol_engine::stream::partials` | 34,289 | yes |
| `wcol_engine_v2::scan_task::task` | 34,045 | |
| `wcol_engine::exec::operators` (row egress and ingress, WCS projection) | 32,303 | partly |
| `hashbrown::raw` | 30,965 | |
| `wcol_engine_v2::finalise::values` | 27,802 | |
| `wcol_engine::program::fragment` | 27,361 | partly |
| `wcol_engine::ops::sort` (`sort_rows`) | 26,023 | |
| `wcol_engine::ops::parquet_source` (the engine's scanner op) | 25,834 | yes |
| `wcol_engine::ops::finalize` | 24,590 | yes |
| `wcol_engine::ops::aggregate` | 23,469 | yes |
| `wcol_reducer_v2::step` | 23,391 | |
| `wcol_engine::spill::r2` | 21,472 | yes |
| `wcol_engine::ops::exchange` (`split_owned_batch`) | 21,286 | |
| `wcol_predicate::text::retain_slices` (two monomorphisations) | 20,213 | |
| `wcol_engine::exec::fetch_stage` | 18,618 | yes |
| `compact_parquet_thrift::encode::page` (Parquet sink) | 18,018 | |

1. `BatchFilter` and the partial types come through `wcol_engine::for_v2`; the rest is the
   engine's reducer.
2. The sink (`encode` 62 KB, `partitioned` 30 KB) is used by v2's `row_sink`. The engine's decoder
   (`batch_decode` 28 KB, `page_cursor` 26 KB, `numeric_scan` 15 KB, `page_compact` 14 KB,
   `stream_wcs` 6 KB) is old host only.
3. `StreamPoolSession::step` (38 KB) inlines every driver, so it includes the `Graph` arm.

### Largest single functions (named build)

| Bytes | Function |
|---:|---|
| 37,835 | `wcol_engine_v2::stream_pool::StreamPoolSession::step` |
| 35,285 | `wcol_scanner_v2::column::ChunkReader::fill` |
| 23,393 | `wcol_engine::ops::query::batch::groups::…::consume_groups` |
| 21,937 | `wcol_engine_v2::scan_task::source::ParquetScanV2::open` |
| 21,273 | `wcol_scanner_v2::Scanner::step` |
| 20,333 | `wcol_engine_v2::scan_task::task::ScanTask::open` |
| 20,308 | `wcol_engine_v2::scan_task::combine::CombineOutput::go` |
| 20,074 | `wcol_engine::exec::colocated_plan::open_fragment_graph` |
| 19,396 | `wcol_engine::formats::parquet::page_cursor::ValueDecoder::feed_one` |
| 18,319 | `core::slice::sort::stable::quicksort::quicksort` (for `BatchQuery::emit_slots`) |
| 18,033 | `wcol_engine::formats::parquet::batch_decode::ParquetDecode::fill_batch` |
| 16,781 | `wcol_engine_v2::stream_pool::StreamPoolSession::complete_read_at` |
| 15,104 | `wcs_sp_open_graph` |
| 14,929 | `wcol_engine::ops::exchange::split_owned_batch` |
| 14,558 | `compact_parquet_thrift::encode::page::encode_direct` |
| 14,158 | `wcol_scanner_v2::retain_fallback` |
| 14,029 | `wcol_reducer_v2::step` |

There are only 1,103 functions in the shipped binary: fat LTO at `opt-level = 3` folds most of the
code into a few dozen very large ones.

## Generics, std, panics and formatting

| Family | Bytes | Items | Charged to |
|---|---:|---:|---|
| `core::slice::sort` (stable driftsort and unstable ipnsort instances) | 228,097 | 146 | `ops::query` 80.5 K, `graph_host` 18.5 K, `wcol_scanner_v2` 15.4 K, `colocated_plan` 15.1 K, `scan_task::source` 13.3 K, `ops::finalize` 12.7 K, `finalise::values` 12.2 K, `predicate::compile` 12.2 K, `reducer_v2` (spill, step) 18.4 K, `ops::sort` 6.4 K |
| `core::ptr::drop_in_place` | 127,427 | 208 | entry points and vtables 43 K, `stream_pool` 15 K, `graph_host` 14 K, `colocated_plan` 11 K, `formats::parquet` 9 K |
| `GenericShunt` / `try_process` (`collect::<Result<Vec<_>, _>>`) | 57,613 | 41 | program and footer decoders: `formats::parquet` 14 K, `predicate::compile` 12 K, `program::fragment` 8 K, `scan_task::program` 4.5 K |
| `alloc::collections::btree` | 44,504 | 43 | `stream_pool` 24 K, `parquet_source` 8 K, `fetch_stage` 3 K |
| `Debug` impls (reached through `fmt` vtables) | 41,782 | 83 | about 80 `{:?}` in non-test code: engine 38, engine-v2 28, scanner 7, reducer 5, predicate 2 |
| other `core::fmt` and `Display` | ~10,000 | ~50 | |
| panicking functions | 958 | 16 | plus about 7 KB of panic-location path strings in data |

Panics are already `panic=abort`, so there is no unwinding. What is left of the panic path is
formatting the message and the `Location` strings.

Data (72 KB): about 38 KB is printable strings, mostly error messages, of which 7.2 KB are source
paths for panic locations. The rest is tables.

## How it grew

The same build and `wasm-opt` pass at commits on the branch's first-parent line. Each commit was
extracted with `git archive`, its mtimes reset, and built into its own target directory.

| Commit | What | Bytes | Gzipped | Step |
|---|---|---:|---:|---:|
| `dc532c1` | reducer v2 sparse sketches (the doc's 1,362,356) | 1,362,356 | 493,876 | |
| `a56abb3` | v2 host code moved into `wcol-engine-v2`, host per job | 1,360,967 | 490,008 | −1 K |
| `09a358a` | v2 finaliser task | 1,406,975 | 506,447 | **+46 K** |
| `229e54f` | | 1,407,609 | 506,801 | |
| `51e4600` | merge: scan task rows to ranges and Parquet (scanner v2 enters the node build) | 1,600,069 | 575,427 | **+192 K** |
| `4dfe15e` | finaliser row tail | 1,607,658 | 578,085 | +8 K |
| `889dbb7` | combine in the scan task | 1,668,520 | 600,713 | **+61 K** |
| `4c85b1e` … `46f6fd2` | keyless fold, Snappy, LIKE, raw-value combiner updates | 1,692,548 | 611,765 | +24 K |
| `c4d7957` | combiner group ids from the scan | 1,669,791 | 602,654 | −23 K |
| `2695745` | | 1,671,430 | 603,364 | |
| `5a1599b` | lent PLAIN strings, fused page-boundary filters, adaptive combining | 1,816,086 | 654,683 | **+146 K** |
| `af612f1` | HEAD | 1,818,612 | 656,487 | +3 K |

Gzipped sizes here are Python's zlib at level 6, about 0.2% under Node's `gzipSync`.

By module, `229e54f` → `51e4600` (+199 K in the named build): `stream_pool` +42 K, sort instances
+30 K, `wcol_scanner_v2` +22 K and its page and delta decoders +11 K, `scan_task::source` +20 K,
drops +20 K, `ops::query` +18 K.

`2695745` → `5a1599b` (+149 K): `wcol_scanner_v2::column` +35 K (`ChunkReader::fill`),
`wcol_predicate` +37 K (`text::retain_slices` ×2 20 K, `compile` 10 K, `integer`, `batch`),
`scan_task::combine` +23 K, `scan_task::task` +23 K, `retain_fallback` +14 K, `reducer_v2::step`
+11 K. Against that, `stream_pool` −28 K and `reducer_v2::drive` −18 K, which were inlined
elsewhere.

None of these steps lowered the code they replace, because the engine host still links it.

## Candidate cuts

Measured means a build of a scratch copy; estimated means taken from the attribution above
(named bytes × 0.975, gzip at about 0.35 of bytes). The figures do not add up: the first two
overlap with everything below them.

| # | Cut | Saves (bytes / gzipped) | Result | What it takes |
|---|---|---|---|---|
| 1 | **Remove the engine host from the node build** (`Driver::Graph`, `GraphHost`, `BatchQuery`, the engine's scanner and fetch stage, the old operators and spill) | **measured −845,967 / −303,155** | 972,645 / 353,332 | Phase 6 cut-over: `Host::V2` must run every job the node runs today, including the ones it now refuses (`V2Refusal`: aggregates reducer v2 lacks, scans that send rows) and every opcode `open_wcol_plan_shared` hands to `GraphHost` (`exec/wcol_session.rs`): `OP_NODE_FRAGMENT`, `OP_COORDINATOR_FRAGMENT`, `OP_PAGE_COMPACT`, `OP_WCS_PARTIAL_REDUCE`, `OP_FINALIZE_FRAGMENT`, `OP_SHARD_EXPORT` and `OP_HASH_REDUCER`. After that, delete the code instead of gating it. The experiment made `Driver::Graph` uninhabited (an `Infallible` field) and left `open_graph` refusing non-v2 programs. |
| 2 | **Build the Wasm at `opt-level = "s"`** | **measured −588,444 / −164,752** | 1,230,176 / 491,735 | A Wasm-only profile override (`--config profile.release.opt-level="s"` in `build-split-wasm.mjs`, or a `[profile.wasm]` that inherits release), leaving native at 3. **Needs a speed check first**: Miniflare ClickBench timings at 3 against s on the hot scan, filter and reducer kernels. `"z"` measured 1,039,108 / 430,763. Keeping scanner v2, predicate and reducer v2 at 3 per package measured 1,316,546 / 517,966 (still over on gzip): under fat LTO per-package levels do little. |
| 1 + 2 | both | measured | 658,122 / 270,986 | |
| 3 | Fewer sort instances | est. −40 to −60 K / −15 to −20 K after #1 (about 75 K of sort code remains on v2 paths) | | Sort `u32` permutations or `(key, index)` pairs through one comparator type, and use `sort_unstable` where order between equal keys does not matter (each stable sort brings driftsort and its small-sort helpers). The 80 K in `BatchQuery` goes with #1. |
| 4 | Error messages without `Debug` | est. −30 to −40 K / −10 K | | Replace the ~80 `{:?}` in error paths with `Display` or fixed text, so the derived `Debug` impls and `core::fmt`'s debug builders drop out. Also stops the vtable-only instances in the "FFI exports" row. |
| 5 | `BTreeMap` out of `stream_pool` | est. −20 K / −7 K | | Use a sorted `Vec` or `hashbrown`, which is already linked. The `parquet_source` and `fetch_stage` btree code goes with #1. |
| 6 | Kernel duplication from `5a1599b` | est. −10 to −30 K | | `retain_slices` is monomorphised twice (10.7 K + 9.5 K), and `ChunkReader::fill` is one 35 K function with every page kernel inlined. Measure `#[inline(never)]` on the cold arms (`retain_fallback`, the dictionary and acceptance builders) against speed. Uncertain until measured. |
| 7 | Decoders without `collect::<Result<…>>` | est. −20 to −30 K | | Plain loops in the program, catalog and footer decoders, which are cold. Low priority: #2 shrinks the same code. |
| 8 | `panic_immediate_abort` | est. −15 to −25 K | | Nightly `-Zbuild-std`. The toolchain is pinned to stable, so this is not worth doing on its own. |
| 9 | `wasm-opt -Oz` instead of `-O3` | measured −6,006 / −1,041 | | Not worth it: `wasm-opt` is not the lever, rustc's inlining is. |
| 10 | Diagnostics exports (`wcs_last_*`, `dict_traffic`, `mem_growth`, `spill_boundary`) | ~2 K | | Negligible. Deleted with the engine host's telemetry, 2026-12-09. |

What is **not** there: the dependency tree for `wasm32-unknown-unknown` is `wcol-engine`,
`wcol-engine-v2`, `wcol-scanner-v2`, `wcol-reducer-v2`, `wcol-predicate`, `compact-parquet-thrift`,
`hashbrown`, `xxhash-rust`, `memchr`, `rustc-hash`, `dlmalloc` and `thiserror`. There is no planner
(`PLANNER_EXPORTS` is checked), no gzip or zstd, and `wcol-engine`'s default `sqlite` feature is
native only. No feature pulls in code by default that the node does not use. The only code the
node carries without running it is the engine host itself, and only for jobs that pick v2.

**Reading.** Only #1 and #2 are big enough to close the gap on their own. #1 is phase 6's own
end state and needs no trade-off, but it waits on the v2 host covering every node opcode. #2 is a
one-line build change whose speed cost is unknown. #3 to #7 together come to roughly 120 to
180 KB of bytes and 40 to 60 KB gzipped, which is not enough while the engine host is linked.

## Appendix: scripts

`attribute.py`: whole-binary attribution by module.

```python
"""python3 attribute.py named.wasm named-top.csv DEPTH"""
import csv, json, re, subprocess, sys
from collections import defaultdict
wasm, top, depth = sys.argv[1], sys.argv[2], int(sys.argv[3])
STD = re.compile(r"^<?(core|alloc|std|compiler_builtins)::")
def mod(name):
    if name.startswith('"function names"') or name.startswith("custom section"):
        return "(names/debug, stripped in shipped)"
    if name.startswith("data segment"):
        return "(data segments)"
    m = re.match(r"^<?((?:[a-z_][a-z0-9_]*::)+)", name)
    if not m:
        return "(exports/tables/unnamed)"
    return "::".join(m.group(1).strip(":").split("::")[:depth])
rows = [(r["Name"], int(r["ShallowSize"])) for r in csv.DictReader(open(top))
        if not r["Name"].startswith(("Σ", "..."))]
by, stdnames = defaultdict(float), []
for n, s in rows:
    if STD.match(n): stdnames.append(n)
    else: by[mod(n)] += s
def owners(node, seen):
    out = set()
    for c in node.get("callers", []):
        n = c["name"]
        if n in seen: continue
        if STD.match(n): out |= owners(c, seen | {n})
        else: out.add(mod(n))
    return out
for i in range(0, len(stdnames), 25):
    js = json.loads(subprocess.run(["twiggy", "paths", wasm, *stdnames[i:i+25], "-d", "10", "-r", "40",
                                    "--format", "json"], capture_output=True, text=True).stdout)
    for node in js:
        o = owners(node, {node["name"]}) or {"(std, unresolved owner)"}
        for m in o: by[m] += node["shallow_size"] / len(o)
tot = sum(s for _, s in rows)
for k, v in sorted(by.items(), key=lambda kv: -kv[1]):
    if v >= 2000: print(f"{int(v):9d} {100*v/tot:5.1f}%  {k}")
print(f"{tot:9d} total")
```

`moddiff.py`: diff two named builds by module, ignoring symbol hashes.

```python
"""python3 moddiff.py A.wasm B.wasm DEPTH"""
import csv, io, re, subprocess, sys
from collections import defaultdict
def load(w, depth):
    out = defaultdict(int)
    txt = subprocess.run(["twiggy", "top", "-n", "100000", "--format", "csv", w],
                         capture_output=True, text=True).stdout
    for r in csv.DictReader(io.StringIO(txt)):
        n = r["Name"]
        if n.startswith(("Σ", "...", '"function', "custom")): continue
        m = re.match(r"^<?((?:[a-z_][a-z0-9_]*::)+)", n)
        k = ("::".join(m.group(1).strip(":").split("::")[:depth]) if m
             else ("(data)" if n.startswith("data") else "(exports/other)"))
        out[k] += int(r["ShallowSize"])
    return out
a, b = load(sys.argv[1], int(sys.argv[3])), load(sys.argv[2], int(sys.argv[3]))
d = {k: b.get(k, 0) - a.get(k, 0) for k in set(a) | set(b)}
print(f"total {sum(d.values()):+d}")
for k, v in sorted(d.items(), key=lambda kv: -abs(kv[1]))[:18]:
    print(f"{v:+8d}  {k}")
```

**Measuring a past commit.** Extract it with `git archive <commit> rust | tar -x -C <dir>`, then
`find <dir> -type f -exec touch {} +`, and build with a `CARGO_TARGET_DIR` of its own. Cargo leaves
the directory out of a path crate's metadata hash and checks freshness by mtime, so without the
`touch` an older checkout's sources look older than the cached artifacts. Cargo then links stale
crates from another tree, or fails to build.
