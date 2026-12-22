# CSV: can WCOL query it directly?

An exploration on branch `csv-lab`, 2026-12-22. The prototype there is for measuring, not for
merging.

## Recommendation

**Yes, it is worth doing, as a second source of the scan task.** Everything after the scan stays
as it is: one graph, one scheduler, the same reducers.

- **Speed:** on ClickBench's hits as CSV, a query takes 0.25 to 0.36 of DuckDB 2.0.1's time. On a
  file of three short columns or of long text it takes 0.30 to 0.60. All answers are equal.
- **Memory:** 26 to 61 MiB at peak, against DuckDB's 232 to 326 MiB.
- **Cost:** the prototype is 1,229 production lines, 2.1% more than main. My estimate for a version
  fit for main is 1,400, plus 500 of tests. No new dependency.
- **It does not replace Parquet.** On hits the same queries of the same rows as Parquet are 7 to 200
  times faster again. A `GROUP BY` of long text, where the work is the grouping, gains only 1.5
  times. A file that is queried often should still be converted.

Do it only if people will bring CSV files to WCOL: a dropped file in the browser, or a first look
from the command line. If they will not, "convert it with DuckDB first" costs no code, and took
9 to 12 s for the 3.3 GB file.

## Numbers

### Time

GitHub runners, four cores, four threads, warm files, whole process, median of five runs in turn,
in ms, from run [51183433103](https://github.com/davidgtonge/wcol/actions/runs/51183433103). That
run is marked failed because its last step, WCOL's own conversion, met a TIMESTAMP column (see (b)
below), after these times. The two other runs,
[51179792427](https://github.com/davidgtonge/wcol/actions/runs/51179792427) and
[51184822852](https://github.com/davidgtonge/wcol/actions/runs/51184822852), gave the same ratios
within 0.02, on the same x86-64 CPU and on an older arm64 one.

- `hits`: 4 million rows, 105 columns, 3,283 MB as CSV, 708 MB as Parquet.
- `narrow`: 40 million rows of `RegionID, UserID, AdvEngineID`, 1,011 MB.
- `text`: 4 million rows of `WatchID, URL, Title, Referer`, 1,285 MB.

| | arm64, Neoverse-V3 | | | | x86-64, Xeon 6975P-C | | | |
|---|---|---|---|---|---|---|---|---|
| Query | WCOL CSV | DuckDB CSV | ratio | WCOL Parquet | WCOL CSV | DuckDB CSV | ratio | WCOL Parquet |
| `hits`: `COUNT(*)` | 414 | 1662 | 0.25 | 2 | 830 | 2537 | 0.33 | 4 |
| `hits`: filter with `SUM` | 423 | 1668 | 0.25 | 9 | 841 | 2565 | 0.33 | 17 |
| `hits`: `GROUP BY RegionID` | 439 | 1678 | 0.26 | 19 | 871 | 2572 | 0.34 | 35 |
| `hits`: `GROUP BY SearchPhrase` | 436 | 1706 | 0.26 | 43 | 875 | 2608 | 0.34 | 85 |
| `hits`: `GROUP BY UserID, SearchPhrase` | 487 | 1751 | 0.28 | 66 | 976 | 2699 | 0.36 | 134 |
| `narrow`: `COUNT(*)` | 182 | 573 | 0.32 | 1 | 337 | 957 | 0.35 | 3 |
| `narrow`: `GROUP BY RegionID` | 302 | 699 | 0.43 | 125 | 587 | 1180 | 0.50 | 198 |
| `text`: `COUNT(*)` | 136 | 348 | 0.39 | 1 | 259 | 519 | 0.50 | 3 |
| `text`: `GROUP BY URL` | 220 | 487 | 0.45 | 144 | 454 | 758 | 0.60 | 285 |

On `hits` that is about 7.9 GB/s on arm64 and 4.0 GB/s on x86-64, from the page cache. A file on a
slower disk is read at the disk's speed by either engine.

### Instructions

Cachegrind, one thread, arm64 container, 500,000 rows, 437,476,744 bytes, 875 bytes a row. Whole
process.

| Query | WCOL CSV | a byte | a row | DuckDB CSV | a byte | WCOL Parquet |
|---|---|---|---|---|---|---|
| `COUNT(*)` | 1,727 M | 3.9 | 3,454 | 13,438 M | 30.7 | 1.9 M |
| filter with `SUM` | 1,816 M | 4.2 | 3,632 | 13,529 M | 30.9 | 25 M |
| `GROUP BY RegionID` | 1,821 M | 4.2 | 3,643 | 13,563 M | 31.0 | 40 M |
| `GROUP BY SearchPhrase` | 1,766 M | 4.0 | 3,532 | 13,489 M | 30.8 | 71 M |

Of WCOL's, 337 M is planning: sampling the file and finding the 104 places to cut it. Reading the
types from fewer of those places would save most of it. DuckDB's sniffer alone takes 2,454 M.

Other shapes, `COUNT(*)` and then a `GROUP BY`, WCOL against DuckDB: three short columns 473 M and
2,016 M, 1,272 M and 3,433 M; long text 747 M and 1,869 M, 896 M and 2,077 M.

### The parser alone

Same file, same count, one column wanted.

| Parser | Instructions a byte |
|---|---|
| ours, NEON intrinsics | 1.4 to 1.6 |
| ours, safe Rust (what the prototype uses) | 2.8 to 3.0 |
| `simd-csv` 0.19, rows only | 2.1 |
| `simd-csv` 0.19, fields | 5.1 |
| `csv` 1.4 | 17.3 |

### Converting to Parquet

Instructions as above, one thread, Snappy.

| | WCOL, by the prototype and the existing writer | DuckDB `COPY` |
|---|---|---|
| 8 columns | 3,086 M | 14,791 M |
| 102 columns (all but the three TIMESTAMPs) | 20,406 M | 29,549 M |

So converting the whole file costs WCOL about as much as eleven queries of the CSV, and converting
the columns a user needs about two.

In time, at four threads, 3.3 GB: DuckDB converts it in 9.0 to 12.0 s. WCOL took 9.4 s on arm64 and
10.8 s on x86-64 in the same run where DuckDB took 10.5 and 11.6, for three columns fewer. So **WCOL
has no real lead in converting today**: the step I timed keeps rows by a `LIMIT`, which I believe
sends them through one task to write (not profiled).

## 1. Where CSV enters

**(a) A second source for the scan task: chosen.** The planner samples the file, works out its
columns and types, and cuts it into splits that each start at a row's start. Each split is planned
as a row group whose every column chunk is the whole split. Claims, placement, reducers and
finalisers then need no change. The scan task gets an enum of two sources, Parquet and CSV, that
lend the same batches.

What the planner needs, and what it lacks:

- **Schema:** from the samples.
- **Row estimate:** bytes divided by the sample's average row. Since it is an estimate, `COUNT(*)`
  must read the file.
- **Splits:** 4 MiB each. At each cut the planner reads 64 KiB and takes the first newline after
  which eight rows have the right number of fields.
- **No statistics.** Nothing is skipped, the second-pass read of late columns is off, and a
  `GROUP BY` always partitions, as the planner cannot see that a key has few values.

A cut can be wrong, if a quoted field holds text that looks like rows. **The scan catches it.** The
first split starts at a row, so if every split's rows end exactly where it ends, every split starts
at one. A split that does not fails the query with an error. DuckDB has the same limit: on a file
built for it, with such a field across the edge of its 32 MB buffer, it also stops with an error
and asks for `parallel = false`. A `LIMIT` query that stops early does not check the splits it did
not finish.

**(b) Convert to Parquet first: mostly comes with (a).** A scan that lends batches can already
write them as Parquet, by the sink that exports and `WITH` tables use, and the prototype does. On
its own, (b) needs all of (a) but about 60 lines, so it saves nothing. One gap: **WCOL's writer
refuses TIMESTAMP columns**, so today it cannot convert `hits` whole. Keeping the converted file
beside the CSV means deciding when it is stale, a new concept, so leave that to the caller.

**(c) Convert small files in memory: no.** It is (b) with one more path to keep. A small CSV is
already fast by (a): at the speeds above 100 MB is about 25 ms.

## 2. Parsing speed

- **What the best do.** simdcsv and `simd-csv` make bit masks of quotes, delimiters and newlines 64
  bytes at a time, and find what is inside quotes with a prefix XOR. DuckDB walks a state machine a
  byte at a time, in parallel over 32 MB buffers. Polars has its own SIMD splitter, and `arrow-csv`
  uses `csv-core`, a scalar state machine (both from memory, not checked).
- **What we add.** WCOL knows which columns a query names. It counts delimiters by population count
  and visits only the wanted fields. That is why ours beats `simd-csv`, which reports every field:
  a row here has 105 and a query wants two.
- **No crate fits.** `simd-csv` is the closest. It pulls from a reader, where WCOL's tasks are
  handed bytes, and it takes nearly twice the instructions here. Our inner loop is 178 lines.
- **SIMD.** The prototype has no intrinsics. The compiler makes vectors of it on NEON, SSE2 and
  Wasm. NEON intrinsics halve the parser's count, but bring `unsafe` code and a second version to
  keep. Leave them out until a profile asks for them.
- **Numbers and dates** go straight to columns, without a string in between. Text is lent from the
  bytes read, without a copy.

## 3. Types and odd files

The rules, kept as few as agree with DuckDB on ordinary files:

- Delimiter: whichever of `,` `|` `;` and tab gives every sampled row the same number of fields,
  and the most of them. Quote `"`, doubled inside a field.
- Type: the first of BOOLEAN, DATE, TIMESTAMP, BIGINT, DOUBLE and VARCHAR that reads every sampled
  value. `007` and `+7` are text.
- Header: the first row, if it does not read as the columns' types, or if every column is text.
- NULL: an empty field, quoted or not. DuckDB does the same.
- **A later value that does not fit its type fails the query,** naming the column, the value and
  the byte. DuckDB does the same with the line number. A query that does not read that column
  still succeeds, in both.
- A blank line is skipped; in a file of one column it is a NULL. A byte order mark, CRLF, and a
  last row without a newline are fine.

I ran 39 small files through both. These differ:

| File | DuckDB | Prototype | For main |
|---|---|---|---|
| Spaces around numbers | BIGINT | text, **quietly** | read as DuckDB does |
| Integers past 64 bits | HUGEINT | DOUBLE, **quietly losing digits** | refuse |
| `# comment` lines | skipped | taken as data, **quietly** | refuse, or leave |
| Text that is not UTF-8 | error | passed through, **quietly** | error |
| `2020-01-02T03:04:05Z`, `03:04:05` | TIMESTAMPTZ, TIME | text | add both |
| `2020-01-02 03:04` | TIMESTAMP | text | add |
| `21-02-2000` | DATE | text | leave as text |
| A quote inside an unquoted field | text | error | leave |
| `\"` escapes, `'` quotes | sniffed | error | leave |
| Newlines of CR alone | read | error | leave |

DuckDB samples 20,480 rows. The prototype samples 2,048 at the start and the first rows of every
split, so on a large file it sees a late change of type more often.

## 4. Interface

- **Command:** `native_run data.csv 'SELECT ... FROM hits'` works in the prototype, by the file's
  suffix.
- **Job API:** a source is CSV if its key ends in `.csv` or it says `"format": "csv"`. The `types`
  field that a source already has is the place to override a sniffed type. Nothing else is new.
- **Browser and Workers:** both read a footer first and pass it to the planner. For a CSV they
  read the head and the cuts instead: about 80 lines of TypeScript and one more planner input. A
  dropped file needs no server. A URL needs range requests, as Parquet does. **Not built or
  timed.**
- **gzip and zstd CSV: not at first.** Such a file cannot be split, so one worker decompresses it
  all, and WCOL's lead mostly goes. Refuse it by name.

## 5. Memory

Per worker: two buffers of one split, 8 MiB, plus 17 bytes a row and column for a batch of 4,096
rows. That is 0.14 MiB for two columns and 7 MiB for all 105. It is reserved before the scan opens,
like any task's floor, and does not grow.

- The longest row is one split, 4 MiB. A longer one fails the query. DuckDB's limit is 2 MB.
- Text in an answer is copied once, by the sink or reducer that keeps it, as for Parquet.
- Very large files need larger splits, so that planning does not read thousands of cuts. At a
  limit of 4,096 cuts a 75 GB file has 18 MiB splits, so 37 MiB a worker.

Peak resident memory measured on the 437 MB file (WCOL given 2 GB, DuckDB its default):

| | WCOL, 1 thread | DuckDB, 1 thread | WCOL, 4 threads | DuckDB, 4 threads |
|---|---|---|---|---|
| filter with `SUM` | 26 MiB | 258 MiB | 54 MiB | 321 MiB |
| `GROUP BY SearchPhrase` | 32 MiB | 232 MiB | 61 MiB | 326 MiB |

With four threads, WCOL runs the `GROUP BY` in a budget of 100 MiB, and refuses 60 MiB before it
starts, as its tasks' floors do not fit.

## 6. Cost

- **Production lines:** 1,229 more by `scripts/loc.ts` (57,334 to 58,563): the scan source 385,
  the row finder 178, the types 191, the enum of sources 131, the planner's sampling 224, the rest
  wiring. For main, add about 80 for the per-table format and the types above, and about 80 of
  TypeScript.
- **Dependencies:** none.
- **New concepts:** a dialect, a split, and a table's format.
- **New mutable state:** the scan's two buffers and its batch arrays, both owned by the one scan
  task. They are kept because each batch reuses them; making them anew would allocate for every
  4,096 rows.
- **Size,** built on x86-64 in CI, bytes and then gzip:

| | main | with CSV | more |
|---|---|---|---|
| node Wasm (runs the scan) | 1,668,458 / 625,976 | 1,712,813 / 649,878 | 44,355 / 23,902 |
| coordinator Wasm (samples and plans) | 2,603,084 / 996,760 | 2,645,583 / 1,014,058 | 42,499 / 17,298 |
| `native_run` | 4,288,272 | 4,347,088 | 58,816 |

**The node Wasm's gzip ceiling is 647,000, so this build is 2,878 bytes over it.** The ceiling would
have to rise, or CSV be a build option as gzip and ZSTD pages are.


What the prototype does that main should not:

- It passes the dialect as a job-wide hint. A table should say its own format.
- It marks a CSV table by a missing Parquet field, and stores splits as Parquet column chunks. So
  a file with fewer than four bytes before its first row fails to open, because no Parquet page
  starts there.
- `COUNT(*)` reads column 0, because a split's bytes belong to its columns.

## Not checked

- The browser, Workers and R2: no host code was written for them.
- Full hits as CSV (about 75 GB), or any file larger than memory.
- Cold reads from disk.
- Files from other tools. All large files here were written by DuckDB from ClickBench's hits.

## Decisions for the owner

1. Is CSV wanted now? It adds a format to keep, for users who may be better served by one line on
   converting.
2. If so, which first: the command line, or the browser, where a dropped CSV has no DuckDB beside
   it?
3. May the node Wasm's gzip ceiling rise, or should CSV be a build option there?
4. Is refusing odd files (backslash escapes, stray quotes, compressed CSV) acceptable? DuckDB
   reads them.
