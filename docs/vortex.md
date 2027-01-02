# Vortex files

The native command reads a [Vortex](https://vortex.dev) file as a table, when it is built to:

```text
cargo build --release -p wcol --bin wcol --features native,vortex
wcol hits.vortex 'SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID'
```

The code is behind the `vortex` cargo feature, which is off: the released programs do not have it,
and the browser and Workers do not read Vortex. Without it, such a file is refused, and the message
says that the build does not read Vortex.

A file is Vortex if it starts with `VTXF`, whatever its name. A table of Vortex has one file, and a
query may join it with other tables, of Vortex, CSV or Parquet.

## How it is read

Planning (`wcol-plan/src/plan/vortex.rs`) reads the footer, at the end of the file: the columns,
their types, the rows, and where each column's chunks lie. It cuts the rows into splits, which scans
claim as they claim the row groups of a Parquet file. A scan (`wcol-exec/src/tasks/scan/vortex.rs`)
reads the segments of the columns that the query uses, and no others, and `wcol-vortex` decodes
them into the batches that every scan lends. From there the query runs as over Parquet.

**Splits** have up to 131,072 rows, and more in a file of over 33 million. Columns have chunks of
their own, often of other lengths, so a split ends where a cut divides the fewest bytes of the
columns read: at the end of every column's chunk if there is such a place, in the second half of the
split. Each scan is planned splits that lie next to each other and keeps to them, so it reads a
chunk that is cut between two of them once. One that has read its own takes the later half of those
that the scan with the most has left. A chunk that is cut between two scans is read by both, and
each decodes only its own rows of it.

**A filter goes first.** The columns that `WHERE` tests are decoded one after another, each for the
rows that the tests before it left, and numbers before text. The other columns are decoded for the
rows that passed, and where a batch has none they are neither decoded nor read. An `OR` or a regular
expression is tested afterwards, on all its columns. `ORDER BY` a number with `LIMIT` drops in the same way
the rows that are past the worst kept so far. `COUNT(*)` alone reads only the footer.

**Zones that cannot match are passed over.** The default writer says of each 8,192 rows of a column
what its least and greatest values are. Where they show that no row passes a comparison, an `IN` or a
`LIKE 'begins with%'`, those rows are decoded in no column, and a chunk of only such rows is not
read. Of floats, of zones without a value, and of bounds the file does not know or keeps in an encoding
that is not read, they show nothing, and the rows are tested one by one.

**A text that repeats is looked at once** where the file holds the column's texts in a dictionary: a
`LIKE`, a `GROUP BY` or a function of the text works on its entries. Not over a dictionary of more
than 2 MiB, nor where the query gives rows rather than groups: there each row's text is made first.

**A segment is held whole** while its rows are read, one for each column. So a scan needs the
largest segment of each column that it reads, and room to decode into. If `--memory` has less, the
query is refused before it runs, and the message names the column that takes the most and the size
of its largest segment. The size of decoded text is not known then, so a scan with little room can
still stop at a dictionary that does not fit, and says how much it needed. Fewer `--threads` leave
more for each scan.

## What is read

Files as the default writer of Vortex gives them for numbers, booleans, text, dates, times and
decimals, NULLs included, of the frozen edition `core2026.08.1`. Tested with files of `vortex-data`
0.99.0.

| The file's type | In a query |
|---|---|
| `bool` | BOOLEAN |
| `i8` to `i32`, `u8`, `u16` | INTEGER |
| `i64`, `u32` | BIGINT |
| `f32`, `f64` | FLOAT, DOUBLE |
| `utf8` | VARCHAR |
| `binary` | BLOB |
| `vortex.date` in days | DATE |
| `vortex.time` in milliseconds, microseconds or nanoseconds | TIME |
| `vortex.timestamp` in any unit | TIMESTAMP, and in UTC if it has a time zone |
| `decimal` of up to 18 digits | DECIMAL |

A query reads each as it reads the same values of a Parquet file. Zones are passed over by dates,
times and decimals as by whole numbers.

`--types COLUMN=DATE` or `TIMESTAMP_S` reads whole numbers as dates or times, as it does in a
Parquet file.

## What is refused

Each with a message that names it:

- A column of another type: `u64`, `f16`, a list, a struct, another extension type, a decimal of
  over 18 digits or with a scale below 0, a date in milliseconds, or a time in seconds. The file
  opens, and a query is refused when it uses the column, as `SELECT *` does.
- A column in a layout or an encoding that is not read, such as the `vortex.pco` and `vortex.zstd` of
  the compact writer. The query is refused when it reads that column.
- Several files as one table, and a file in S3 or at a URL.
- A text value longer than 2 MiB.

A damaged file is an error and never a crash. The format has no checksum of its data, so damage that
still decodes gives wrong values, as in any file without one.

[The design](diary/decisions/vortex-scanner.md) says why it is built as it is.
