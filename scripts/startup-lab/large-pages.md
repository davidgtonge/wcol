# Large pages: which files fail, and what would fix them

Lab notes, 2026-12-22. Nothing here is built. The full design for streaming a page is in
`rust/wcol-parquet/docs/large-pages.md`; this adds measured files and a cheaper option.

## What fails

A scan holds each column's current page whole and decompressed, in at most about 58 MiB (of the
scan's 60 MiB, `SCAN_BYTES_LIMIT`). DuckDB writes a text column's chunk as one page of up to 100 MiB.
So a DuckDB file with long texts fails with `PageTooLarge` for most queries that read that column,
whatever `--memory` is.

Files written by DuckDB 1.3.2, read by `native_run` of main (218393bc) in the arm64 container, with
default memory. "Works" means it gave an answer; the answers were not compared with DuckDB's.

| File | Largest text page | `LIKE` count | One row by id | `SELECT * LIMIT 10` |
|---|--:|---|---|---|
| `dict10000x300`: 200k rows, texts of 300 characters | 51 MB for the whole chunk | works | works | works |
| `body300`: 200k rows, a title column and texts up to 400 characters | 52.5 MB | works | works | fails: 52.5 MB beside 28.2 MB of other pages |
| `body1k`: 200k rows, texts up to 1,200 characters | 104.9 MB | fails | fails | fails |
| `rg1m_dict20000x1200`: a dictionary of 20,000 long texts | 34 MB for the whole chunk | works | works | works |
| `rg1m_dict40000x1200`: a dictionary of 40,000 long texts | 64.5 MB | fails | fails | fails |
| `hits_subset_500k`: 105 columns | 27.6 MB | works | not run | fails: the pages together |

On `body1k`, `COUNT(*)`, queries that do not read `body`, and `ORDER BY id DESC LIMIT 10` work.
The last reads only the second row group's last page, which is smaller.

`SELECT * LIMIT 10` on `body300` and `hits_subset_500k` fails because of the sum of the pages. The
late read (branch `limit-reads-late`) reads columns in groups, which is meant to fix that case. It
cannot fix one page over the limit.

Files from writers that close a page near 1 MiB should not fail this way. ClickBench's full file is
one (largest data page 1.44 MiB, by the design's own measurement). No other writer's file was tried.

## Commands

`$H` is `data/hits_subset_500k.parquet`; run in an empty folder.

```sh
duckdb -c "COPY (SELECT row_number() OVER () AS id, EventDate AS day, Title AS title, (Title||' '||URL||' '||Referer||' '||URL)[:400] AS body FROM '$H' WHERE length(Title||URL)>20 LIMIT 200000) TO 'body300.parquet' (FORMAT parquet)"
duckdb -c "COPY (SELECT row_number() OVER () AS id, EventDate AS day, Title AS title, repeat(Title||' '||URL||' '||Referer||' ', 1+(1000/(1+length(Title||URL||Referer)))::INT)[:1200] AS body FROM '$H' WHERE length(Title||URL)>20 LIMIT 200000) TO 'body1k.parquet' (FORMAT parquet)"

# D distinct texts of N characters. dict10000x300: ROWS=200000 and no ROW_GROUP_SIZE.
# rg1m_*: ROWS=1000000 and ", ROW_GROUP_SIZE 1000000" after "FORMAT parquet".
duckdb -c "SET memory_limit='3GB'; SET threads=2; COPY (WITH t AS (SELECT row_number() OVER () AS k, repeat(Title||' '||URL||' '||Referer||' ', 1+(1300/(1+length(Title||URL||Referer)))::INT)[:($N-8)] AS s FROM '$H' WHERE length(Title||URL)>20 LIMIT $D) SELECT i AS id, lpad(k::VARCHAR,8,'0')||s AS body FROM range($ROWS) r(i) JOIN t ON t.k = 1 + i % $D) TO 'out.parquet' (FORMAT parquet)"

# What DuckDB wrote: the encoding (PLAIN or RLE_DICTIONARY) and size of each chunk.
duckdb -c "SELECT row_group_id, num_values, encodings, total_uncompressed_size, total_compressed_size FROM parquet_metadata('body1k.parquet') WHERE path_in_schema='body'"

native_run body1k.parquet "SELECT COUNT(*) FROM hits WHERE body LIKE '%google%'"
native_run body1k.parquet "SELECT id, body FROM hits WHERE id = 150000"
native_run body1k.parquet "SELECT * FROM hits LIMIT 10"
```

The first fails with:

```
task 0: the scan task failed: scanner: column body in row group 0: PageTooLarge(TooLarge { page: 104857649, held: 0, arena: ... })
```

## Three ways to fix it

Sizes are per column and per scan running at once. P is the page's decompressed size, D the
dictionary page's. A dictionary is charged 2.25 D: its values, 4 bytes an entry for their ends, and a
byte an entry for the filter, each sized for the most entries D could hold (`Dictionaries::bytes_for`).
A scan that hands on rows is charged a copy too.

| | PLAIN text page | Dictionary page | Parquet crate files (owner's sign-off) |
|---|---|---|---|
| Today | P, fails past about 58 MiB | its page D, and 2.25 D for the dictionary; the page fails past about 58 MiB | |
| 1. Ask for a page's room when one does not fit | P: up to 100 MiB from DuckDB | as today, without the limit | `arena.rs`, `lib.rs`, perhaps `column.rs` |
| 2. Stream PLAIN pages | about 4.4 MiB, or 0.7 MiB with 128 KiB reads | as today | `codec.rs`, `codec/gzip.rs`, `page.rs`, `encoding.rs`, `column.rs`, `schedule.rs`, `lib.rs` |
| 3. Stream dictionary pages | as today | 2.25 D, and a window of about 0.25 MiB | `codec.rs`, `codec/gzip.rs`, `page.rs`, `column.rs`, `lib.rs` |

**1. Ask for room.** A dictionary that does not fit already does this. The scan stops, asks its host
for a grant (`DictionaryRoom` in `wcol-exec/src/tasks/scan/source.rs`), and goes on from the same page
(`Scanner::grow_dictionaries`). A page would ask the same way, up to the footer's bound. Nothing is
reserved until a large page comes, so files that work today keep their memory. A budget without the
room still refuses the page. The cost is memory: eight scans of one such column at once hold up to
800 MiB, and of three such columns 2.4 GiB. While the arena grows, the old and the new one may both
exist, unless the pages are few enough to load again.

Raising the limit at planning time instead would touch no Parquet file, but it is worse. The footer
bounds a page only by its whole chunk, so on ClickBench's file every scan of a text column would
reserve far more than it uses, and take it from the reducers.

**2. Stream PLAIN pages.** The column decompresses into a small window and decodes rows as batches ask
for them. It needs, for each streamed column: the window, a buffer for levels (2 bytes a row), two
read buffers of its own, and its own decompressor. The existing design covers this. It does not
cover zstd, whose window can be as large as the page.

**3. Stream dictionary pages.** Ids can point at any entry, so the dictionary itself must stay whole in
memory. Streaming saves only the second copy, the page in the arena. It is simpler than 2: a
dictionary is decoded as fast as it is decompressed, so it needs no level buffer and no read buffers
of its own. It needs 2's sliding window in the codecs first.

## Suggested order

Take 1 first. It is the smallest change, follows a path that exists, and makes all the files above
work where the machine has the memory. Take 2 if such files must also run in little memory, as on
Workers. Take 3 only if large dictionaries turn out to matter: DuckDB kept one only for few distinct
texts here (5,000 of 122,880 rows, not 10,000).

Not measured: the time any of these costs, how far back Snappy copies reach in real files (2 and 3
rely on 64 KiB), and pages from writers other than DuckDB 1.3.2.
