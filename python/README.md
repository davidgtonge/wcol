# wcol

SQL over Parquet and CSV files on disk, inside Python. The [WCOL](https://wcol.dev) engine is
written in Rust and runs on every core of your machine, in the same process as your code. There is
no server and no database file. Answers are [Arrow](https://arrow.apache.org), and the package needs
no other.

It is not on PyPI yet. To build it from the repository you need
[Rust](https://rustup.rs) and `pip install maturin`, in a virtual environment:

```sh
npm run build:python
```

```python
import wcol

sql = """
  SELECT RegionID, COUNT(*) AS visits, SUM(UserID) AS ids
  FROM hits GROUP BY RegionID ORDER BY visits DESC LIMIT 10"""

for row in wcol.query({"hits": "hits.parquet"}, sql):
    print(row)  # {'RegionID': 229, 'visits': 235008, 'ids': 598570440268490874131795}
```

The first argument names the tables. Each is one file or a list of files with the same columns:
`{"orders": ["2025.parquet", "2026.parquet"], "customers": Path("customers.parquet")}`.

Which SQL runs is in
[the SQL reference](https://github.com/davidgtonge/wcol/blob/main/docs/sql.md).

## Reading an answer

Nothing runs until you read the answer. You can read it once: as Arrow, a row at a time, or into
[a Parquet file](#writing-an-answer-as-parquet).

```python
# As Arrow, by any library that takes its C streams.
table = pyarrow.table(wcol.query(tables, sql))
frame = polars.DataFrame(wcol.query(tables, sql))
frame = pandas.DataFrame.from_arrow(wcol.query(tables, sql))

answer = wcol.query(tables, sql)
duckdb.sql("SELECT * FROM answer WHERE visits > 1000")

# A row at a time, as a dict. This needs no library.
for row in wcol.query(tables, sql): ...
```

Arrow is several times as fast as rows, so use it for large answers.

The query waits for its reader, so a large answer does not fill memory. To read one as Arrow a
batch at a time, use `pyarrow.RecordBatchReader.from_stream(answer)`. Leave a loop early, or close
the reader, and the query stops. So does Ctrl-C.

## Writing an answer as Parquet

```python
written = wcol.query(tables, sql).write_parquet("totals.parquet")
print(written.rows, written.bytes, written.files)
```

The engine writes the files itself, so the rows never become Python objects. A name that ends in
`/` makes a folder of files, one for each task that writes. The name must be new, and the folder it
goes in must be there. It appears only when every file is complete: if the query fails, or Ctrl-C
stops it, nothing is left.

`answer.columns` names an answer's columns, and the answer can still be read or written after.

## Many queries

`connect` keeps the files open for many queries:

```python
with wcol.connect({"hits": "hits.parquet"}) as db:
    for row in db.query("SELECT COUNT(*) AS n FROM hits"):
        print(row["n"])
    regions = polars.DataFrame(db.query("SELECT DISTINCT RegionID FROM hits"))
```

Any thread may ask, and the queries run one at a time. A query starts when its answer is read, and
waits until the answer that another thread is reading has ended. A thread that is itself in the
middle of an answer cannot wait for it, so there a second query is a `RuntimeError`. Read the first
to its end or close its reader, or use `wcol.query()` for one of them.

Each query reads the files as they are when it starts. Once the connection is closed it takes no more
queries. An answer that is being read can be read to its end, and then the files close.

## Files in S3

With `s3=True`, on `query` or `connect`, a table's files may be Parquet files in S3:

```python
wcol.query({"hits": "s3://my-bucket/hits.parquet"}, sql, s3=True)
```

It needs AWS credentials where the AWS tools have them, in environment variables, the shared files or
a container's role
([the whole list](https://github.com/davidgtonge/wcol/blob/main/docs/command.md#files-in-s3-and-at-urls)),
and none for a public bucket. S3 charges for each request, and for bytes that leave its region: a
query makes one request for each file, to open it, and more for the columns it reads.

- It is off unless you ask, and no environment variable turns it on. If others choose the names of
  the files, leave it off: they would read with your credentials.
- Write the name as a string, as `Path` takes a `/` out of `s3://`.
- `connect` opens a file in S3 again for each query, so that it sees a new version.
- Copy a CSV file to your machine first, and name each file, as `*` is not expanded. Answers are
  written to your machine only.
- A file at a URL is not read: copy it first.

## Values

What a value is depends on its column's type, never on the value.

| Column | In a row | As Arrow |
| --- | --- | --- |
| INT8, INT16, INT32 | `int` | `int32` |
| INT64, `COUNT` | `int` | `int64` |
| `SUM` of any integers | `int` | `decimal128(38, 0)` |
| FLOAT; DOUBLE, `AVG` | `float` | `float`; `double` |
| DECIMAL | `Decimal`, or `int` if it has no digits after the point | `decimal128` |
| BOOLEAN | `bool` | `bool` |
| text | `str` | `string` |
| bytes (BLOB) | `bytes` | `binary` |
| UUID | `uuid.UUID` | `arrow.uuid` |
| DATE | `datetime.date` | `date32` |
| TIME | `datetime.time` | `time32`, `time64` |
| TIMESTAMP | `datetime.datetime`, in UTC if the file says so | `timestamp` |
| NULL | `None` | null |

Python's dates end with the year 9999 and its times are in microseconds. If a value does not fit,
the row is refused and not rounded. Arrow has every value.

In a row, a second column named `a` is called `a:1`. Arrow keeps the names as they are.

## Options

```python
wcol.query(tables, sql, threads=4, memory=512 * 2**20)
```

- `threads`: one for each core by default.
- `memory`: how many bytes the query may use. For `query` the default is a quarter of what the
  process may use, and five queries at once may use five times as much. For `connect` it is half,
  as only one query runs.
- Past its memory, a query writes to temporary files. If it cannot, it is refused.
- What queries have freed goes back to the system a second after the last one ends.
- A table's files are all open at once, so it can have about as many as the system lets a process
  open (`ulimit -n`). Each is read on its own, so more files need more memory.
- Integer columns that hold dates can be named:
  `{"hits": {"files": "hits.parquet", "types": {"EventDate": "DATE", "EventTime": "TIMESTAMP_S"}}}`.
- A table can be one CSV file, whose name ends in `.csv`. Its columns' types come from samples of
  it, and `"types": {"Code": "VARCHAR"}` reads a column as text instead. See
  [how CSV is read](https://github.com/davidgtonge/wcol/blob/main/docs/csv.md).

## Errors

A query that fails raises a `wcol.WcolError` with a `code`:

- `WCOL_REFUSED`: WCOL does not support this SQL, or cannot run it in this much memory.
- `WCOL_BAD_INPUT`: a file or column that is not there, a file in S3 that you may not read, a file that is not valid Parquet or CSV, or text that is not SQL, such as a string that never ends.
- `WCOL_RETRYABLE`: the machine failed, such as a full disk, S3 did not answer, or a file was written to meanwhile.
- `WCOL_CLOSED`: the connection was closed before the answer was read.
- `WCOL_BUG`: a fault in WCOL. Please [report it](https://github.com/davidgtonge/wcol/issues).

Most failures come before the first batch. If one comes later while another library reads the
answer, you get that library's own error, such as `pyarrow.ArrowInvalid`, with our code in its text.

## Where it runs

CPython 3.10 or later, but not its free-threaded build, on:

- Linux x64 and arm64, with glibc 2.28 or later. Alpine does not have glibc: use an image such as
  `python:3.14-slim`.
- macOS on Apple silicon.
- Windows x64.

On x64 the CPU needs AVX2: Intel since 2013, AMD since 2015.

It reads files on local disk and [in S3](#files-in-s3), not over HTTP, and writes them on local disk.
It does not read Arrow in memory yet.

## Licence

MIT. The wheels include the licences of the libraries inside them.
