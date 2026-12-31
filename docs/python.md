# Python

The `wcol` Python package runs queries inside your own process, and hands the answers to Polars, pandas or pyarrow as [Arrow](https://arrow.apache.org). There is no server.

It is not on PyPI yet, so you build it. In a virtual environment, with [Rust](https://rustup.rs) 1.94 or newer and Node.js:

```sh
git clone https://github.com/davidgtonge/wcol
cd wcol
pip install maturin
npm run build:python
```

It needs CPython 3.10 or newer, on 64-bit Linux and Windows or a Mac with Apple silicon.

## Run a query

Name each table and its file, then write the SQL. This one reads the repository's sample file:

```python
import wcol

tables = {"hits": "data/hits_subset_500k.parquet"}
sql = """
  SELECT RegionID, COUNT(*) AS n
  FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 5"""

for row in wcol.query(tables, sql):
    print(row["RegionID"], row["n"])
```

A table can also be a list of Parquet files with the same columns, or one [CSV file](https://github.com/davidgtonge/wcol/blob/main/docs/csv.md). The SQL is the same as [everywhere else](queries.md).

## Load an answer into Polars or pandas

For a large answer, give it to a library that takes Arrow. This is several times as fast as reading rows:

```python
import pandas, polars, pyarrow

frame = polars.DataFrame(wcol.query(tables, sql))
frame = pandas.DataFrame.from_arrow(wcol.query(tables, sql))
table = pyarrow.table(wcol.query(tables, sql))
```

Nothing runs until you read the answer, and you can read each answer once. `DataFrame.from_arrow` needs pandas 3 or newer.

## Use it beside DataFusion

If you have a session of the [`datafusion`](https://datafusion.apache.org/python/) package, `from_arrow` makes a table there of a WCOL answer:

```python
from datafusion import SessionContext

ctx = SessionContext()
with wcol.connect(tables) as db:
    ctx.from_arrow(db.query("""
      SELECT RegionID AS region, COUNT(*) AS n
      FROM hits GROUP BY RegionID"""), name="regions")

print(ctx.sql("SELECT region, n FROM regions ORDER BY n DESC LIMIT 5"))
```

You choose which queries go to WCOL: DataFusion does the rest itself, over tables you name to it separately, even if they are of the same files. The answer is held in memory for as long as it is a table there, so have WCOL do the grouping or filtering first. DataFusion reads names in lower case unless you quote them, which `AS region` avoids.

There is no plug-in that has WCOL speed up a DataFusion session in Python, as [there is in Rust](datafusion.md): [why not](diary/experiments/datafusion-python-plug-in.md).

## Write an answer as Parquet

```python
written = wcol.query(tables, sql).write_parquet("regions.parquet")
print(written.rows, written.bytes, written.files)
```

This is quick and takes little memory, as the rows never become Python's. A name that ends in `/` makes a folder of files. The name must be new, and it appears only once every file is complete: [what else to expect](transform.md#on-your-machine).

## Run many queries

`connect` keeps the files open from one query to the next:

```python
with wcol.connect(tables) as db:
    for row in db.query("SELECT COUNT(*) AS n FROM hits"):
        print(row["n"])
    regions = polars.DataFrame(db.query("SELECT DISTINCT RegionID FROM hits"))
```

Its queries run one at a time, from any thread.

## Read files in S3

```python
wcol.query({"hits": "s3://my-bucket/hits.parquet"}, sql, s3=True)
```

It finds your credentials [as the `wcol` command does](command.md#files-in-s3-and-at-urls). It is off unless you ask for it: if others choose the names of the files, they would read with your credentials. S3 charges for each request, and a query makes at least one for each file.

## Set the memory and threads

```python
wcol.query(tables, sql, threads=4, memory=512 * 2**20)
```

Memory is in bytes. A query uses at most a quarter of what your process may use unless you say otherwise, and writes to temporary files what does not fit.

[The package's page](https://github.com/davidgtonge/wcol/blob/main/python/README.md) has the rest: which Python type each column becomes, and what each error means.
