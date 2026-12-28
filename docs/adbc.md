# WCOL as an ADBC driver

A prototype. It is not released, and its options and layout may change.

[ADBC](https://arrow.apache.org/adbc/) is one interface to many databases, with Arrow for the answers. A program loads a database's driver, a shared library, and calls the same functions whatever the database. This driver runs WCOL inside the program: there is no server, and the database is a folder of Parquet files.

## Try it

From the repository, with [Rust](https://rustup.rs) and a Python environment:

```sh
cargo build --release -p wcol-adbc --manifest-path rust/Cargo.toml
pip install adbc_driver_manager pyarrow
python3 - <<'END'
import adbc_driver_manager.dbapi as adbc
wcol = "rust/target/release/libadbc_driver_wcol.so"  # .dylib on a Mac
with adbc.connect(driver=wcol, db_kwargs={"uri": "data"}, autocommit=True) as db, db.cursor() as cursor:
    print(cursor.execute("SELECT COUNT(*) FROM hits_subset_500k").fetchall())
END
```

## The database

The one option is `uri`, the path of a folder on this machine. Its tables are:

- **a file** `orders.parquet`, the table `orders`;
- **a folder** `orders` with Parquet files of the same columns in it, the table `orders`. Folders within it are not looked in.

Names are the same in any case. A name that starts with `.` is no table's. There are no catalogs or schemas, so a table is named alone: `orders`, not `main.orders`.

## Statements

- **Queries** are WCOL's: [the SQL reference](sql.md). An answer is made as it is read, a little ahead of its reader. Letting go of its reader stops the query, and so does ADBC's cancel. Each query uses every core and up to a quarter of the memory that the process may use.
- **`CREATE [OR REPLACE] TABLE name AS query`** writes `name.parquet`. The file gets its name once it is whole, in one step. A query that reads the table before that reads the old one to its end, and if the statement fails, the old one stays.
- **`DROP TABLE [IF EXISTS] name`** deletes the table's file.

**The driver replaces and deletes files that it did not write,** if a statement names their table. It changes no table that is a folder. A new table's name has only letters, digits, `_` and `-`. After a power cut the newest tables may be damaged, as the driver does not wait for the disk to have them.

## Failures

| ADBC's status | What it means |
|---|---|
| `NOT_IMPLEMENTED` | WCOL does not run this SQL, or read this file, or the driver has not this function |
| `INVALID_ARGUMENT` | The SQL or the file is wrong |
| `IO` | The machine failed: another try may work |
| `INTERNAL` | A bug in WCOL |
| `NOT_FOUND`, `ALREADY_EXISTS` | A table to drop, or to make |
| `CANCELLED` | The client cancelled it |

A query waits for its first rows before it gives an answer, so most failures come with their status. A failure after that ends the stream, which has only its message.

## Not there

Views, `INSERT`, incremental models and bulk ingest; transactions, as each statement is committed as it ends; parameters, `GetInfo` and statistics; CSV files, Iceberg tables and files in S3. `GetObjects` tells a column's name and place, and `GetTableSchema` its type.
