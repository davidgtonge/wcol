# CSV files

The native command reads a CSV file as a table:

```text
wcol data.csv 'SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID'
```

A file is CSV if its name ends in `.csv` or `.tsv`. The browser and Workers do not read CSV: the
code is behind the `csv` cargo feature, which only `native` turns on.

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
