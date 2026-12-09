# Scanner v2 baseline: the current engine scanner

The engine's scanner has since been deleted, with `examples/baseline.rs` and `examples/codecs.rs`
that measured it; they are in the history before that change. These numbers stay as the record.

The numbers scanner v2 is measured against. Recorded 2026-12-02 on an Apple M4 (10 cores,
24 GiB), on AC power with Low Power Mode off and no other heavy process running; rustc 1.94.0,
fat LTO, one codegen unit; repository at `901d876` plus the uncommitted reducer v2 work, which
does not touch the engine.

```text
cargo run --release --example baseline --config 'profile.release.lto="fat"' \
    --config 'profile.release.codegen-units=1'
```

What it measures: the current scanner (`NumericScan`, as driven by `tests/oracle/engine.rs`)
decoding every column chunk of `data/hits_subset_500k.parquet` (500,000 rows, 105 columns,
5 row groups, all Snappy) from memory, 32,768-row batches copied into reused buffers, best of 3
runs per column. Reads, the fetch stage and batch assembly (`fill_batch`) are excluded: this is
decode alone. "Peak MiB" is the most heap the column's decode held above where it started.

Three separate runs took 840, 910 and 887 ms for all columns; the third is recorded below.
Expect runs to differ by up to about 8%.

## By type and encoding

```text
type and encoding            cols  comp MiB   raw MiB        ms  Mrows/s raw MB/s
byte_array dictionary          28      37.6     189.3     233.5     59.9      811
int32 dictionary               68       6.3      16.9     609.6     55.8       28
int64 dictionary                8       9.0      26.5      41.3     96.8      641
int64 plain                     1       3.8       3.8       2.4    209.4     1597
all columns                   105      56.7     236.5     886.8     59.2      267
```

## What stands out

- **Dictionary-encoded int32 columns are two thirds of the time:** 68 small-integer columns
  hold 6.3 MiB compressed and 16.9 MiB raw, yet take about 610 ms of the 887 ms: about 9 ms
  each (3 to 12 ms), 55 million rows/s, under 30 MB/s of raw data. A column of mostly one value
  (`IsArtifical`, 0.1 MiB) costs 11 ms. Per-row work dominates, not bytes.
- **Strings decode at about 1 GB/s of raw data** (`Title`, `URL`, `Referer`), but
  `Title` holds **63 MiB** of heap at its peak to decode 21 MiB of compressed data: about
  three times its compressed size, for one column.
- **Plain int64** (`WatchID`) runs at 1.6 GB/s and 209 million rows/s: close to a copy.

These are the targets: per-row cost on small dictionary-encoded integers, and peak memory on
large string columns, while matching or beating everything else.

## Scanner v2's page path, so far

`examples/decode.rs` decodes every column of the hits subset with `page.rs` (header,
decompression, dictionary, levels and values, numbers resolved through the dictionary as the
engine does), timing each column with the engine and with v2 in turn, best of 3. On battery,
so the two are compared with each other, not with the table above (2026-12-03):

```text
type and encoding         engine ms      v2 ms  v2/eng
byte_array dictionary         413.7      237.3    0.57
int32 dictionary              936.9      105.3    0.11
int64 dictionary               68.8       30.5    0.44
int64 plain                     3.5        0.5    0.15
all                          1423.0      373.6    0.26
```

It is not yet the scanner: no column state across pages, batches or reads. It shows the
kernels' share of the time: v2 decodes the hits subset in about a quarter of the engine's time,
and the dictionary-encoded int32 columns in a ninth.

## Scanner v2, measured (phase 5)

Recorded 2026-12-04 on the same Apple M4, on AC power with Low Power Mode off; rustc 1.94.0,
fat LTO, one codegen unit; repository at `0f0247a` plus the uncommitted scanner v2 work, with
the fixes measuring led to (below). Three runs of `examples/scan.rs`, two of
`examples/decode.rs` and one of `examples/latency.rs`, after those fixes; the runs agree to
within 4% unless noted, and the second of each is shown. A fourth run of `scan`, for memory
after the last fix, ran about 25% slower throughout, the engine too, and gives memory only. The
engine runs beside v2 in each example, so compare the two columns of a table, not this table
with the first one: the engine took 775 to 792 ms here against 887 ms on 2026-12-02.

### In memory

`scan` runs the whole `Scanner`, column by column: a host answers each read at once from
memory, and everything else is the scan's own work (scheduling, pages streaming into the arena,
the batch rule). `decode` runs `page.rs` alone, the page path, as before.

```text
type and encoding         cols  engine ms  v2 scan ms  v2/eng  page path ms
byte_array dictionary       28      216.0       132.3    0.61         132.3
int32 dictionary            68      536.1        60.0    0.11          58.4
int64 dictionary             8       37.4        19.1    0.51          18.6
int64 plain                  1        2.1         0.3    0.16           0.2
all, column by column      105      791.6       211.7    0.27         209.5
```

- **v2 decodes the hits subset in about 0.27 of the engine's time,** and the dictionary-encoded
  int32 columns, two thirds of the engine's time, in 0.11.
- **The scanner costs about 1% over the page path** (212 against 210 ms): reads, scheduling,
  streaming and the batch rule are nearly free.
- **Every column in one scan** takes 227 to 242 ms, 7 to 14% more than column by column, in 49
  batches rather than 17. `Title`, `URL` and `Referer` are read as values, not dictionary ids,
  since their data pages are not dictionary-encoded, and they share the 4 MiB string buffer:
  `Title`'s region, 58% of it, fills at about 11,000 rows, cutting each batch short. A larger
  buffer gives fewer batches: before it was shared, `Title` had 4 MiB to itself, and the scan
  took 216 to 220 ms in 29 batches.
- `Title` is the slowest column against the engine, at 0.72 to 0.76 (69 against 91 to 96 ms).

### Memory

v2's memory is exactly `bytes_for`, less its 16 MiB read window here, since the baseline
excludes reads. Budgets are sized two ways: from the footer alone, as a planner must, and
tight, the least that works, read from the page headers. A scan has a 4 MiB string buffer if
any of its columns may need one (`string_share`), and none otherwise.

```text
column            engine peak MiB   v2, footer-sized   v2, tight
Title                        63.4               85.0        32.1
Referer                      19.1               35.1        15.0
URL                          16.9               32.7        14.2
SearchPhrase                  1.9                1.7         1.2
WatchID (int64)               2.6                3.2         1.3
IsArtifical (int32)           0.5                0.4         0.3
every column at once            -              203.1        86.2
```

- **Tight, v2 holds half the engine's peak on the large string columns** (32 against 63 MiB for
  `Title`), and its memory is fixed before the scan starts.
- **Footer-sized, it holds more.** Each chunk of the hits subset is one page, so the arena must
  hold a whole decompressed chunk, which the footer bounds well. A dictionary is charged its
  page or 4 bytes an entry, whichever is larger, and the entries' ends take as much again.
- **Every column at once takes 86 MiB tight and 203 MiB footer-sized,** against 194 and 359
  before the fixes below: one 4 MiB string buffer rather than 28 (108 MiB less), and pages
  charged twice only in chunks whose footer lists DELTA_BYTE_ARRAY, which none here does.

### Wasm

`examples/wasm_memory.rs` scans every column of every test file and of the hits subset, each
alone and all at once, natively and under `wasmtime`: `new` allocates exactly `bytes_for`, and a
scan allocates nothing. Scanning every hits column, the linear memory grew by exactly
`bytes_for` (219.0 MiB, footer-sized, read window included; 374.6 MiB before the fixes): the
allocator adds nothing.

### Under read latency

`latency` simulates reads that take `latency + len / 100 MB/s` each, up to `window` at once;
decoding costs its real time. 100 MB/s a read is an assumption; 170 ms is the ranged R2 GET
measured before. Reads of up to 2 MiB, bridging 128 KiB gaps; read-ahead may hold
`window - 1` buffers; budgets footer-sized. Elapsed ms, with 2 or 16 row groups queued:

```text
every column (30 reads, 57 MiB; decoding alone 217 to 261 ms)
latency ms   window 1      2      4      8     16    (queued 2 / 16)
         0   808/817  431/435 299/289 239/238 238/252
        50  2328/2262 1165/1147 631/595 349/345 326/295
       170  5952/5743 2968/2972 1590/1558 835/825 679/530

EventDate, CounterID, URL (9 reads, 7 MiB; decoding alone 25 to 30 ms)
latency ms   window 1      2      4      8     16    (queued 2 / 16)
         0   102/103  100/102  57/58   58/46   57/45
        50   553/551  302/301 201/157 201/101 201/97
       170  1632/1632 851/851 561/512 561/341 562/218
```

- **With no latency, decoding is the limit from a window of 8:** every column runs at 91% of
  decoding speed.
- **At R2's latency, how many row groups are queued matters as much as the window.** A row group
  is asked for only once another finishes decoding, and that waits on its reads, so with 2
  queued no more than two row groups' reads are in flight, however wide the window. With 16,
  the narrow scan at 170 ms takes 218 ms against 562, and every column 530 ms against 679.
  Queued row groups cost only bookkeeping; the window bounds the bytes.
- **No read was ever dropped:** the rule that drops the latest read when the queue's head would
  wait forever is a safety net these scans never needed.
- Before the shared string buffer, two runs gave the same picture (every column 517 ms at
  170 ms with a window and queue of 16; the narrow scan 212 ms).

### Found by measuring, and fixed

- **The scanner asked for row groups late,** only once decoding waited, not once it had room
  and nothing left to read, so reads stopped while it decoded. Fixed in `lib.rs`, with a test;
  every column at 50 ms with a window of 8 went from 389 to 346 ms.
- **`queued_row_groups` should be at least the window,** so that read-ahead can fill it: now
  documented, and the examples queue as many as the window.
- **Footer-only budgets charged every byte-array chunk twice** for DELTA_BYTE_ARRAY pages.
  The footer now keeps each chunk's data-page encodings (`encoding_stats` where it has them,
  else `encodings`), and planners charge twice only the chunks that may use it.
- **Per-column string buffers multiplied,** against the crate's rule of one budget for the scan:
  112 MiB of the 194 MiB for every hits column, 100 MiB of it in the 25 columns read as
  dictionary ids, which never used theirs. Now one buffer is split for each row group among
  the columns whose pages may hold values, in proportion to their chunks' sizes, after chunks
  no larger than an equal part get all of theirs (`docs/scanner.md`, decision 5).

## Every column

```text
column                            type dict  codec comp MiB  raw MiB       ms Mrows/s raw MB/s  peak MiB
WatchID                          int64   no      1      3.8      3.8      2.4   209.4     1597       2.6
JavaEnable                       int32  yes      1      0.0      0.1      9.0    55.3        9       0.5
Title                        byte_array  yes      1     20.9    106.7    103.1     4.8     1034      63.4
GoodEvent                        int32  yes      1      0.0      0.0      7.8    63.9        0       0.5
EventTime                        int64  yes      1      1.5      3.8      5.1    98.4      748       1.8
EventDate                        int32  yes      1      0.0      0.0      7.8    63.9        0       0.5
CounterID                        int32  yes      1      0.0      0.0      7.6    65.6        0       0.5
ClientIP                         int32  yes      1      0.3      1.9      3.1   159.4      601       1.0
RegionID                         int32  yes      1      0.1      0.4      9.6    52.3       45       0.6
UserID                           int64  yes      1      0.5      3.8      3.8   131.5      990       1.5
CounterClass                     int32  yes      1      0.0      0.0      7.9    63.7        0       0.5
OS                               int32  yes      1      0.1      0.3      9.3    54.0       28       0.5
UserAgent                        int32  yes      1      0.1      0.2      9.0    55.3       26       0.5
URL                          byte_array  yes      1      7.1     37.9     38.8    12.9      976      16.9
Referer                      byte_array  yes      1      8.2     40.6     41.0    12.2      990      19.1
IsRefresh                        int32  yes      1      0.1      0.1      9.7    51.7       13       0.5
RefererCategoryID                int32  yes      1      0.1      0.4     10.8    46.2       36       0.6
RefererRegionID                  int32  yes      1      0.1      0.3     10.3    48.5       33       0.6
URLCategoryID                    int32  yes      1      0.0      0.1      9.3    53.6        7       0.5
URLRegionID                      int32  yes      1      0.0      0.1      9.1    54.9        8       0.5
ResolutionWidth                  int32  yes      1      0.1      0.4     10.6    47.1       36       0.6
ResolutionHeight                 int32  yes      1      0.1      0.4     10.0    50.2       42       0.6
ResolutionDepth                  int32  yes      1      0.0      0.1      9.6    52.2       12       0.5
FlashMajor                       int32  yes      1      0.0      0.1      9.5    52.8       12       0.5
FlashMinor                       int32  yes      1      0.1      0.2      9.6    52.2       19       0.5
FlashMinor2                  byte_array  yes      1      0.1      0.3      2.6   190.5      106       0.5
NetMajor                         int32  yes      1      0.0      0.1      8.6    58.2        8       0.5
NetMinor                         int32  yes      1      0.0      0.0      8.5    58.6        5       0.5
UserAgentMajor                   int32  yes      1      0.1      0.3      9.2    54.4       31       0.5
UserAgentMinor               byte_array  yes      1      0.0      0.2      2.1   240.7       92       0.3
CookieEnable                     int32  yes      1      0.0      0.0      8.1    62.0        1       0.5
JavascriptEnable                 int32  yes      1      0.0      0.0      8.3    60.1        1       0.5
IsMobile                         int32  yes      1      0.0      0.0      8.8    57.1        4       0.5
MobilePhone                      int32  yes      1      0.0      0.0      8.4    59.5        5       0.5
MobilePhoneModel             byte_array  yes      1      0.0      0.0      1.6   313.8       18       0.3
Params                       byte_array  yes      1      0.0      0.0      1.4   345.9        0       0.3
IPNetworkID                      int32  yes      1      0.2      0.6     10.4    48.1       62       0.7
TraficSourceID                   int32  yes      1      0.1      0.2      9.3    53.7       24       0.5
SearchEngineID                   int32  yes      1      0.1      0.3     10.6    47.2       26       0.5
SearchPhrase                 byte_array  yes      1      0.7      1.7      7.1    70.3      240       1.9
AdvEngineID                      int32  yes      1      0.0      0.1     10.5    47.4       12       0.5
IsArtifical                      int32  yes      1      0.1      0.1     11.0    45.3       11       0.5
WindowClientWidth                int32  yes      1      0.2      0.6     10.9    45.7       54       0.7
WindowClientHeight               int32  yes      1      0.2      0.5     10.7    46.9       50       0.7
ClientTimeZone                   int32  yes      1      0.0      0.2      9.9    50.5       19       0.5
ClientEventTime                  int64  yes      1      1.5      3.8      5.5    91.7      696       1.7
SilverlightVersion1              int32  yes      1      0.0      0.1      9.6    51.9       13       0.5
SilverlightVersion2              int32  yes      1      0.0      0.1      9.6    51.9        8       0.5
SilverlightVersion3              int32  yes      1      0.1      0.2      9.3    53.9       23       0.5
SilverlightVersion4              int32  yes      1      0.0      0.0      8.1    62.0        0       0.5
PageCharset                  byte_array  yes      1      0.0      0.0      1.6   315.4        5       0.3
CodeVersion                      int32  yes      1      0.0      0.0      8.6    58.0        1       0.5
IsLink                           int32  yes      1      0.0      0.0      8.4    59.7        0       0.5
IsDownload                       int32  yes      1      0.0      0.0      8.0    62.4        0       0.5
IsNotBounce                      int32  yes      1      0.0      0.0      8.2    61.3        0       0.5
FUniqID                          int64  yes      1      0.5      3.8      4.5   111.7      841       1.5
OriginalURL                  byte_array  yes      1      0.3      1.1      3.9   128.0      292       1.2
HID                              int32  yes      1      1.7      1.9      4.0   124.5      474       1.3
IsOldCounter                     int32  yes      1      0.0      0.0      8.4    59.2        0       0.5
IsEvent                          int32  yes      1      0.0      0.0      8.5    58.9        0       0.5
IsParameter                      int32  yes      1      0.0      0.0      8.6    58.3        0       0.5
DontCountHits                    int32  yes      1      0.0      0.0      9.1    55.1        5       0.5
WithHash                         int32  yes      1      0.0      0.0      8.0    62.2        0       0.5
HitColor                     byte_array  yes      1      0.0      0.0      1.5   323.9        7       0.3
LocalEventTime                   int64  yes      1      1.5      3.8      5.6    89.3      678       1.8
Age                              int32  yes      1      0.1      0.1      9.7    51.5       15       0.5
Sex                              int32  yes      1      0.0      0.1      9.4    53.0       10       0.5
Income                           int32  yes      1      0.1      0.1      9.3    53.5       15       0.5
Interests                        int32  yes      1      0.1      0.5     10.2    49.0       48       0.6
Robotness                        int32  yes      1      0.1      0.4      9.6    52.1       39       0.6
RemoteIP                         int32  yes      1      0.3      1.9      3.3   152.4      575       1.0
WindowName                       int32  yes      1      0.0      0.0      7.7    64.9        3       0.5
OpenerName                       int32  yes      1      0.0      0.0      8.4    59.2        0       0.5
HistoryLength                    int32  yes      1      0.0      0.0      8.5    58.7        2       0.5
BrowserLanguage              byte_array  yes      1      0.0      0.1      1.8   284.7       33       0.3
BrowserCountry               byte_array  yes      1      0.0      0.1      2.4   208.4       57       0.3
SocialNetwork                byte_array  yes      1      0.0      0.0      1.5   343.4        0       0.3
SocialAction                 byte_array  yes      1      0.0      0.0      1.4   350.7        0       0.3
HTTPError                        int32  yes      1      0.0      0.0      8.1    61.8        0       0.5
SendTiming                       int32  yes      1      0.0      0.0      8.1    62.1        0       0.5
DNSTiming                        int32  yes      1      0.1      0.4      9.8    51.1       45       0.6
ConnectTiming                    int32  yes      1      0.1      0.5      9.9    50.3       53       0.6
ResponseStartTiming              int32  yes      1      0.5      0.7     11.7    42.6       63       0.8
ResponseEndTiming                int32  yes      1      0.4      0.7     11.3    44.2       58       0.8
FetchTiming                      int32  yes      1      0.3      0.7     11.4    43.7       61       0.8
SocialSourceNetworkID            int32  yes      1      0.0      0.0      8.6    58.2        0       0.5
SocialSourcePage             byte_array  yes      1      0.0      0.0      1.5   331.7        1       0.3
ParamPrice                       int64  yes      1      0.0      0.0      8.4    59.5        0       0.5
ParamOrderID                 byte_array  yes      1      0.0      0.0      1.4   346.8        0       0.3
ParamCurrency                byte_array  yes      1      0.0      0.0      1.4   350.4        0       0.3
ParamCurrencyID                  int32  yes      1      0.0      0.0      8.0    62.4        0       0.5
OpenstatServiceName          byte_array  yes      1      0.0      0.0      1.7   298.9       21       0.3
OpenstatCampaignID           byte_array  yes      1      0.0      0.1      1.8   279.3       32       0.3
OpenstatAdID                 byte_array  yes      1      0.0      0.1      1.9   264.8       56       0.3
OpenstatSourceID             byte_array  yes      1      0.0      0.1      1.7   286.6       38       0.3
UTMSource                    byte_array  yes      1      0.0      0.1      1.9   261.7       45       0.3
UTMMedium                    byte_array  yes      1      0.0      0.1      1.9   262.8       39       0.3
UTMCampaign                  byte_array  yes      1      0.0      0.1      1.8   276.0       68       0.3
UTMContent                   byte_array  yes      1      0.0      0.0      1.6   306.8       24       0.3
UTMTerm                      byte_array  yes      1      0.0      0.0      1.6   310.8       23       0.3
FromTag                      byte_array  yes      1      0.0      0.0      1.4   364.9        0       0.3
HasGCLID                         int32  yes      1      0.0      0.1      9.2    54.2        8       0.5
RefererHash                      int64  yes      1      1.6      3.8      4.5   112.0      846       1.8
URLHash                          int64  yes      1      1.8      3.8      4.0   124.0      937       1.8
CLID                             int32  yes      1      0.0      0.0      8.0    62.8        0       0.5
```
