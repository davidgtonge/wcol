# What a Vortex file of ClickBench holds

> **Open.** The default writer of `vortex-data` 0.99.0 uses 5 layouts and 12 array encodings for ClickBench's 105 columns, all of them of the frozen edition `core2026.08.1`. One encoding, OnPair, is needed by 7 columns and was not on the list we began with.

## Hypothesis

A Vortex file may hold any of about forty wire formats, nested in each other. A native reader need only read those a writer really uses for the data in hand, and the writer's default should stay within a frozen edition, whose formats never change.

## What was tried & results

The sample is 1,000,000 rows of ClickBench's `hits.parquet`: 100,000 rows from the start of every 22nd row group, ten in all, so that values keep their locality. It was written by the Python wheel `vortex-data` 0.99.0, once with its default options and once with its "compact" ones, and each file's layout tree and every array in it were read by a script of our own. The sample has no NULL and no column of floats, dates or timestamps (its dates and times are integers), so nothing here says how those are written.

The edition is no part of a file: a reader knows only the IDs of what is in it. The footer lists every ID the writer was allowed to use, used or not.

**Layouts** (default writer), per column:

| Layout | Columns |
| --- | ---: |
| `zoned(chunked(flat), flat)` | 80 |
| `flat` (one value in the whole column) | 11 |
| `zoned(dict(flat, chunked(flat)), flat)` | 9 |
| `zoned(chunked(dict(flat, flat)), flat)` | 5 |

The root is `vortex.struct`. The second child of `vortex.zoned` is the zone map, which a reader that skips nothing may pass over.

**Arrays** (default writer), zone maps aside. A node is one array in a tree, so a column has many:

| Encoding | Columns | Nodes |
| --- | ---: | ---: |
| `fastlanes.bitpacked` | 89 | 1046 |
| `vortex.primitive` | 82 | 2039 |
| `vortex.constant` | 60 | 230 |
| `vortex.runend` | 60 | 142 |
| `vortex.dict` | 37 | 356 |
| `vortex.sparse` | 22 | 97 |
| `vortex.fsst` | 20 | 117 |
| `vortex.varbinview` | 14 | 56 |
| `fastlanes.for` | 11 | 49 |
| `vortex.onpair` | 7 | 202 |
| `vortex.sequence` | 2 | 15 |
| `vortex.zigzag` | 1 | 2 |

Not used at all: `alp` and `alprd` (there are no floats), `bool`, `varbin`, `rle`, `pco`, `zstd`, and the list, struct and decimal arrays.

**Nesting** goes four deep. There are 128 shapes of tree. Among the commonest:

- `constant`, `bitpacked`, `for(bitpacked)`, `runend(bitpacked, bitpacked)`
- `onpair(primitive, bitpacked, bitpacked, bitpacked(primitive, primitive, primitive))`, where a `bitpacked` with three children has patches
- `dict(bitpacked, onpair(...))`, `dict(bitpacked, fsst(sparse(primitive, primitive), primitive))`
- `dict(runend(bitpacked, bitpacked), varbinview)`
- `fsst(runend(primitive, primitive), dict(runend(primitive, primitive), primitive))`: FSST's own lengths and offsets are encoded arrays too

**Columns readable**, adding to the reader one encoding at a time, whichever adds most, `primitive` being there from the start (it alone reads none):

| Then | Columns readable, of 105 |
| --- | ---: |
| `bitpacked` | 16 |
| `constant` | 28 |
| `runend` | 53 |
| `dict` | 67 |
| `for` | 76 |
| `sparse` | 80 |
| `fsst` | 86 |
| `varbinview` | 95 |
| `onpair` | 102 |
| `sequence` | 104 |
| `zigzag` | 105 |

**Chunks** differ between columns: from 576 rows to 1,000,000 (a constant), most of them multiples of 8,192. No segment is much over 1 MiB, and one of each column's largest together is 24 MB.

**The compact writer** is another matter: `vortex.pco` is in 92 columns and `vortex.zstd` in 24, and `fastlanes.rle` appears. Both codecs would be dependencies, and neither is needed for the default files.

## Decision

Read the default writer's files, and pin to `core2026.08.1`, the oldest frozen edition that has `vortex.onpair`. Every ID outside it, and every ID of it that is not read yet, is refused by name. The compact writer's `pco` and `zstd` are left out. The design is in [vortex-scanner.md](../decisions/vortex-scanner.md).
