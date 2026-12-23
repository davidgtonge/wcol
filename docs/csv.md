# CSV files

The native command reads a CSV file as a table:

```text
wcol data.csv 'SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID'
```

A file is CSV if its name ends in `.csv` or `.tsv`. A table of CSV has one file, and a query may
join it with other tables, of CSV or of Parquet. The browser and Workers do not read CSV: the code
is behind the `csv` cargo feature, which only `native` turns on.

## How it is read

Planning (`wcol-plan/src/plan/csv.rs`) reads the first 4 MiB of the file and 64 KiB at each place
it may be cut: at least 4 MiB apart, and at most 512 of them. From those it takes the delimiter,
the column names and types, and splits that each start at a row. Scans claim splits as they claim
the row groups of a Parquet file. A scan (`wcol-exec/src/tasks/scan/csv.rs`) reads a split 1 MiB at
a time into two buffers and lends its text from them, so what it holds does not depend on the file.

There are no statistics, so no part of the file is skipped, and `COUNT(*)` reads all of it.

**A wrong guess fails and never miscounts.** Planning cannot always tell a row's start from text
inside quotes that looks like rows. The scan can: every split must end where a row ends, or the
query fails and names the byte. A `LIMIT` without `ORDER BY` may end before every split is read, so
one scan runs it alone and in the file's order: it has read each split to its end before it takes a
row of the next. The query also fails for a row with more or fewer fields than the others, and for
a field that does not read as its column's type.

So a file with long quoted text can fail though nothing is wrong with it. `--nodes 1` then reads it
as one split on one thread, and takes the types from its first 4 MiB alone.

**The types come from samples**: up to 20,480 rows of the first 4 MiB, and those of the 64 KiB at
each cut. Two things can lie past them:

- A value that is not of its column's type. The query that meets it fails, and names the column,
  the value and its byte. `--types` then reads the column as text:

  ```text
  wcol data.csv 'SELECT ...' --types OpenstatCampaignID=VARCHAR
  ```

- The first value of a column that is empty in every sample. Such a column is text, with no error:
  `MAX` of 9 and 10 in it is `9`. DuckDB samples 20,480 rows and does the same. `--types` cannot
  yet make it a number.

## What is read

- **Delimiters:** comma, tab, `|` or `;`.
- **Titles:** the first row names the columns if one of its fields does not fit the type of the
  rows below it, or is the only value of its column. It also does if every column is text. Else the
  columns are `column0`, `column1` and so on. A first row of empty fields alone is left out.
- **Quotes:** a field may be in double quotes, with a quote inside it doubled. Quoted fields may
  hold delimiters and line breaks.
- **Rows** end in LF or CRLF. The last may lack its line break. A carriage return elsewhere is a
  character of its field. Blank lines are skipped, except those in a file of one column after its
  first row: each is a NULL.
- **NULL:** an empty field, quoted or not.
- **A row** may be up to 1 MiB long. A query that prints rows, or sends them from one task to
  another, refuses one of more than about 64 KB. `--output` writes longer ones.

| Type | Fields such as |
|---|---|
| BOOLEAN | `true`, `f`, `Yes`, in any case |
| BIGINT | `-12`, with or without spaces around it |
| DOUBLE | `1.5`, `.5`, `1e3`, `nan`, `inf`, with or without spaces before it |
| DATE | `2020-01-02`, with or without spaces around it |
| TIMESTAMP | `2020-01-02 03:04`, with or without `:05` and `.678`, or `T` for the space |
| VARCHAR | anything else, `007` and `+7` included |

These follow DuckDB 2.0.1, whose answers the tests hold. The same rules read the samples and the
rest of the file.

## What differs from DuckDB

Refused, with an error that says so:

- compressed files, zip files and UTF-16
- a quote written `\"`, and a quote inside a field that has none around it
- anything between a closing quote and the next delimiter, such as a space, when its column is read
  or it is in the first row
- rows that end in a carriage return alone
- text that is not UTF-8, when its column is read
- integers past 64 bits, when their column is read (DuckDB's HUGEINT)
- rows of different widths

Taken as they are, where DuckDB may not take them so:

- a line that starts with `#` is a row, and not a comment to skip
- single quotes are characters of their field, and not quotes around it
- a file may have both LF and CRLF. DuckDB refuses some that do

Read as text, where DuckDB finds a type:

- times (`03:04:05`, `24:00:00`), and times with a zone (`2020-01-02T03:04:05Z`)
- dates in other forms (`01/02/2020`, `2020/01/02`, `2020-1-2`), alone or before a time. DuckDB
  has to guess whether the day or the month is first
- times without a zero before the hour (`2020-01-02 3:04:05`)
- hexadecimal and binary integers (`0x10`)

Read as a type, where DuckDB may find another or text:

- dates followed by timestamps in one column are TIMESTAMP. In DuckDB they are text, though not the
  other way round
- `inf` is a DOUBLE. In DuckDB its column is a DATE, or text, unless a number is before it
- a `2020-01-02` is a DATE whatever the file's other columns hold. In DuckDB it is a TIMESTAMP or
  text beside dates in some other forms

Titles told from rows in another way:

- a number above numbers of another type is a row, as in `1.5`, `1`, `2`. DuckDB takes it for a
  title
- digits with marks among them are no plain text here, whether they are times, telephone numbers
  (`555-123-4567`) or addresses (`10.0.0.1`). The first of a column of them is a row, and a text
  above them is a title. DuckDB does so for the dates and times that it reads
- a decimal integer above hexadecimal ones is a title
- a column whose type differs, as listed above, may have its first row told otherwise too

Blank lines before the first row are skipped, and a file of nothing else has no rows. DuckDB counts
rows in such a file, and after a blank line that ends in CRLF it takes the next row for titles.

## Converting to Parquet

`--output` writes the rows of a query as Parquet, whether they come from CSV or from Parquet:

```text
wcol hits.csv 'SELECT * FROM hits' --output hits.parquet
```

The columns keep the types that WCOL read them as. [Transform](transform.md#from-csv) has an example
to run, and the other forms of `--output`.

**Memory does not depend on the file's size, but for the footer.** A scan holds its two buffers,
and the writer one row group, which gets smaller with the budget. The footer lists each column of
each row group, and is held until the end. With few columns it is small: 0.24 MB for ClickBench's
100 million rows of 4 columns, at a limit of 96 MB. With many columns and rows it counts: about 24
MB for each 100 million rows of 105 columns, also at 96 MB. The budget does not count the footer, so
leave room for it: a file several times larger than that needs a higher limit, or the kernel may
kill the command.

### How little memory

This table has the smallest limits that worked, of 96, 80, 64, 56, 48, 40, 32 and 24 MB. Each is a
cgroup's `memory.max` with no swap, so it also counts the kernel's cache of the files. The command
chose its own budget, three quarters of the limit.

| CSV | Rows | Columns | One thread | Its resident memory | Four threads |
|---|--:|--:|--:|--:|--:|
| 437 MB | 500,000 | 105 | 80 MB | 31 MiB | 96 MB |
| 1,623 MB | 2,000,000 | 105 | 80 MB | 32 MiB | 96 MB |
| 6,350 MB | 8,000,000 | 105 | 80 MB | 33 MiB | 96 MB |
| 302 MB | 2,000,000 | 4 | 40 MB | 23 MiB | 64 MB |
| 1,189 MB | 8,000,000 | 4 | 40 MB | 25 MiB | 64 MB |

With four threads only 96 and 64 MB were tried. On one thread, the command stops below these limits
with an error that names the budget. DuckDB 2.0.1 on one thread, with its `memory_limit` at three
fifths of the limit, needed more than 96 MB and at most 192 MB for the 1,189 MB file, and more than
384 MB and at most 768 MB for the 6,350 MB one.

**100 million rows.** ClickBench's 99,997,497 rows of the same 4 columns are 15.14 GB of CSV. On an
x86-64 EPYC 9V45, with fewer limits tried:

| Threads | Limit | Time | Resident memory | Footer |
|--:|--:|--:|--:|--:|
| 1 | 96 MB | 78.5 s | 49 MiB | 0.24 MB |
| 1 | 64 MB | 74.7 s | 45 MiB | 0.28 MB |
| 1 | 48 MB | 76.0 s | 42 MiB | 0.35 MB |
| 4 | 96 MB | 79.7 s | 60 MiB | 0.24 MB |
| 4 | 64 MB | 76.1 s | 56 MiB | 0.28 MB |

At 40 MB on one thread it stopped after 32 s, with the error that names the budget. DuckDB compared
both files made at 96 MB with the CSV: every row was there, with the same types, NULLs and hashes.
The files made at 64 and 48 MB were not compared.

All 105 columns of those rows are 78.49 GB of CSV. On an x86-64 EPYC 9V74:

| Threads | Limit | Time | Resident memory | Footer |
|--:|--:|--:|--:|--:|
| 1 | 96 MB | 691 s | 63 MiB | 23.8 MB |
| 1 | 80 MB | 668 s | 64 MiB | 27.0 MB |
| 4 | 96 MB | 751 s | 86 MiB | 23.8 MB |

DuckDB found every row in both files made at 96 MB, with the same hashes. The file made at 80 MB was
not compared. The CSV lay on a compressed disk, so there was less than that to read. No limit under
80 MB was tried on one thread, and none under 96 MB on four, where little was left. Of the 64 MiB at
80 MB, the footer is most of what 8 million rows did not need.

A command that is killed cannot clean up. It leaves a hidden folder beside its output,
`.<name>.wcol-<pid>`, which may be as large as the file. Delete it before you try again.

**One run was killed, and the cause is not known.** The table of smallest limits is from an x86-64
Xeon 6975P-C. In the same lab on an arm64 Neoverse-N2, these conversions were stopped by a
signal, as when a cgroup goes over its limit. The log has no record from the kernel to confirm that.

- 105 columns on four threads at 96 MB: the files of 2 and 8 million rows. One thread worked at 96
  and 80 MB for every size.
- 4 columns and 8 million rows: at 96, 64, 56, 48 and 40 MB on one thread, and at 64 MB on four.
  80 MB on one thread and 96 MB on four worked. For 2 million rows every limit from 40 MB worked.

It has not come back. Later runs had no kills:

- On a Neoverse-V3 and an EPYC 9V45, 19 conversions of 8 million rows on each, at limits from 40 MB.
- On a Neoverse-N2 with the same runner image, 96 conversions: 8 million rows of 4 columns at 96, 64
  and 48 MB on one thread, and 2 million of 105 at 96 MB on four. The disk's writes were held to 10
  MB/s, to 40 MB/s and not at all. Half of the 96 were by a build that waits for its written pages.

Written pages that wait for a slow disk were the guess, and that last run did not bear it out: they
came to 23 MB at most. The runs differ in other ways. The last one's code was newer, and it wrote
all waiting pages to the disk before each conversion, which the killed run did not. Neither is
shown to be the cause. To be safe, leave more room than the tables have.

A budget under 256 MiB costs an export 10 to 30% of its time, because it gives freed memory back at
once ([why](native-host.md#6-memory-a-floor-reserved-at-open-more-on-demand-each-byte-counted-once)).
Nor are more threads always faster under a tight limit: at 96 MB the 437 MB file took 2.7 s on one
thread and 4.3 s on four.

### Speed and size

With an 8 GiB budget, on the same Xeon, against DuckDB 2.0.1 with its own defaults for Parquet.
Times are medians of three runs, and memory is the most that was resident.

| CSV | Threads | WCOL | DuckDB | WCOL's memory | DuckDB's |
|---|--:|--:|--:|--:|--:|
| 6,350 MB, 105 columns | 1 | 33.2 s | 41.3 s | 107 MiB | 701 MiB |
| 6,350 MB, 105 columns | 4 | 14.1 s | 24.3 s | 265 MiB | 2,138 MiB |
| 1,189 MB, 4 columns | 1 | 4.2 s | 3.8 s | 102 MiB | 366 MiB |
| 1,189 MB, 4 columns | 4 | 1.6 s | 1.8 s | 262 MiB | 771 MiB |

WCOL's files are larger: 1,648 MB against 1,229 for the 105 columns, and 329 against 315 for the
four.

For each CSV of up to 8 million rows, DuckDB read the file converted at 96 MB on one thread, and
found the types, counts, NULLs and values (by hash) of the CSV.

The CSV files are rows of ClickBench's `hits`, with its times as TIMESTAMP and its dates as DATE:
the 500,000 of `data/hits_subset_500k.parquet`, the first 2 and 8 million of ClickHouse's
partitioned files (`hits_0` on), and all 100 million. The four columns are WatchID, UserID,
EventTime and URL.
Measured on GitHub's hosted machines, 2026-12-23.
