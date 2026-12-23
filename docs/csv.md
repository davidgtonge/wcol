# CSV files

The native command reads a CSV file as a table:

```text
wcol data.csv 'SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID'
```

A file is CSV if its name ends in `.csv` or `.tsv`. A table of CSV has one file, and a query may
join it with other tables, of CSV or of Parquet. The browser and Workers do not read CSV: the code
is behind the `csv` cargo feature, which only `native` turns on.

## How it is read

Planning (`wcol-plan/src/plan/csv.rs`) reads the first 1 MiB of the file and 64 KiB at each place
it may be cut: at least 4 MiB apart, and at most 512 of them. From those it takes the delimiter,
the column names and types, and splits that each start at a row. Scans claim splits as they claim
the row groups of a Parquet file. A scan (`wcol-exec/src/tasks/scan/csv.rs`) reads a split 1 MiB at
a time into two buffers and lends its text from them, so what it holds does not depend on the file.

There are no statistics, so no part of the file is skipped, and `COUNT(*)` reads all of it.

**A wrong guess fails and never miscounts.** Planning cannot always tell a row's start from text
inside quotes that looks like rows. The scan can: every split must end where a row ends, or the
query fails and names the byte. A `LIMIT` without `ORDER BY` may end before every split is read, so
one scan runs it alone and in the file's order: it has read each split to its end before it takes a
row of the next. The query also fails for a row with more or fewer fields than the others, and a
field past the sample that does not read as its column's type.

## What is read

- **Delimiters:** comma, tab, `|` or `;`.
- **Titles:** the first row names the columns if one of its fields does not read as its column's
  type, or if every column is text. Else the columns are `column0`, `column1` and so on.
- **Quotes:** a field may be in double quotes, with a quote inside it doubled. Quoted fields may
  hold delimiters and line breaks.
- **Rows** end in LF or CRLF. The last may lack its line break. Blank lines are skipped, except in
  a file of one column, where each is a NULL.
- **NULL:** an empty field, quoted or not.
- **A row** may be up to 1 MiB long.

| Type | Fields such as |
|---|---|
| BOOLEAN | `true`, `f`, `Yes`, in any case |
| BIGINT | `-12`, with or without spaces around it |
| DOUBLE | `1.5`, `.5`, `1e3`, `nan` |
| DATE | `2020-01-02` |
| TIMESTAMP | `2020-01-02 03:04`, with or without `:05` and `.678`, or `T` for the space |
| VARCHAR | anything else, `007` and `+7` included |

These follow DuckDB 2.0.1, whose answers the tests hold.

A column whose samples miss a value of another type fails the query that meets it, and the error
names the column, the value and its byte. `--types` then reads the column as text:

```text
wcol data.csv 'SELECT ...' --types OpenstatCampaignID=VARCHAR
```

## What differs from DuckDB

Refused, with an error that says so:

- compressed files, zip files and UTF-16
- a quote written `\"`, and a quote inside a field that has none around it
- rows that end in a carriage return alone
- text that is not UTF-8, when its column is read
- integers past 64 bits, when their column is read (DuckDB's HUGEINT)
- rows of different widths

Taken as they are, where DuckDB may not take them so:

- a line that starts with `#` is a row, and not a comment to skip
- single quotes are characters of their field, and not quotes around it

Read as text, where DuckDB finds a type:

- times (`03:04:05`), times with a zone (`2020-01-02T03:04:05Z`), and `24:00:00`
- dates written `2020/01/02` or `2020-1-2`
- hexadecimal integers (`0x10`)

## Converting to Parquet

`--output` writes the rows of a query as Parquet, whether they come from CSV or from Parquet:

```text
wcol hits.csv 'SELECT * FROM hits' --output hits.parquet
```

The columns keep the types that WCOL read them as. [Transform](transform.md#from-csv) has an example
to run, and the other forms of `--output`.

**Memory does not depend on the file's size, but for the footer.** A scan holds its two buffers,
and the writer one row group, which gets smaller with the budget. The footer lists each column of
each row group, and is held until the end. At a limit of 96 MB it was 1.9 MB for 8 million rows of
105 columns, the largest conversion tried. By that rate, ClickBench's 100 million rows would make a
footer of about 24 MB. That is an estimate, not a measurement.

### How little memory

The table has the smallest limits that worked, of 96, 80, 64, 56, 48, 40, 32 and 24 MB. Each is a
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

**One machine stopped some of these.** The table is from x86-64 (Xeon 6975P-C). On an arm64
Neoverse-N2, the kernel killed conversions for going over the limit:

- 105 columns on four threads at 96 MB: the files of 2 and 8 million rows. One thread worked at 96
  and 80 MB for every size.
- 4 columns and 8 million rows: at 96, 64, 56, 48 and 40 MB on one thread, and at 64 MB on four.
  80 MB on one thread and 96 MB on four worked. For 2 million rows every limit from 40 MB worked.

The cause is not known. The command's own memory was 32 and 33 MiB in the two kills that reported
it. The rest may be written pages that wait for the disk, which the kernel cannot drop, but no run
has shown this. A later run on a Neoverse-V3 and an EPYC 9V45 had no kills: 19 conversions on each,
of 4 columns at 96, 64, 48 and 40 MB on one thread and of 105 at 96 MB on four, all of 8 million
rows. They held at most 37 MB of such pages. To be safe, leave more room than the table has.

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

For each CSV, DuckDB read the file converted at 96 MB on one thread, and found the types, counts,
NULLs and values (by hash) of the CSV.

The CSV files are rows of ClickBench's `hits`, with its times as TIMESTAMP and its dates as DATE:
the 500,000 of `data/hits_subset_500k.parquet`, and the first 2 and 8 million of ClickHouse's
partitioned files (`hits_0` on). The four columns are WatchID, UserID, EventTime and URL.
Measured on GitHub's hosted machines, 2026-12-23.
