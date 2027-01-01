# The ADBC driver

**This is a prototype.** It is in no release, and its options and layout may change.

[ADBC](https://arrow.apache.org/adbc/) is one interface to many databases, with Arrow for the answers. A program loads a database's driver, a shared library, and calls the same functions whatever the database. This driver runs WCOL inside the program: there is no server, and the database is a folder of Parquet files.

## Try it

From the repository, with [Rust](https://rustup.rs) and a Python environment:

```sh
cargo build --release -p wcol-adbc --manifest-path rust/Cargo.toml
pip install adbc_driver_manager pyarrow
python3 - <<'END'
import adbc_driver_manager.dbapi as adbc
wcol = "rust/target/release/libadbc_driver_wcol.so"  # .dylib on a Mac
with adbc.connect(driver=wcol, db_kwargs={"uri": "data"}, autocommit=True) as db:
    with db.cursor() as cursor:
        print(cursor.execute("SELECT COUNT(*) FROM hits_subset_500k").fetchall())
END
```

## The database

The one option is `uri`, the path of a folder on this machine. Its tables are:

- **a file** `orders.parquet`, the table `orders`;
- **a folder** `orders` with Parquet files of the same columns in it, the table `orders`. Folders within it are not looked in;
- **the tables of its schemas**, named as `marts.orders`. A schema is a folder that the driver made, by `CREATE SCHEMA marts`, and its tables are the files in it: `marts/orders.parquet`.

Names are the same in any case. A name that starts with `.` is no table's. There are no catalogs.

A folder that cannot be read is in no other table's way, and neither is a folder with a link to a Parquet file that is not there, or a link `orders` that leads nowhere: `GetObjects` leaves it out, and a statement that names it fails and says why. As it may hold a table, nothing is made in its place, and `DROP ... IF EXISTS` of it fails too.

A connection has a current schema, `main` until ADBC's option `adbc.connection.db_schema` says another. A table named alone is looked for there, and then in the database's own folder. A query may read tables of any schemas together.

## Statements

- **Queries** are WCOL's: [the SQL reference](sql.md). An answer is made as it is read, a little ahead of its reader. Letting go of its reader stops the query, and so does ADBC's cancel. Each query uses every core and up to a quarter of the memory that the process may use.
- **`CREATE SCHEMA [IF NOT EXISTS] name`** makes a folder, with a mark in it: an empty hidden file, `.wcol-schema`.
- **`DROP SCHEMA [IF EXISTS] name`** deletes that folder, if no table is in it. There is no `CASCADE`.
- **`CREATE [OR REPLACE] TABLE [schema.]name AS query`** writes `name.parquet` in the schema's folder, the current schema's if none is named. The file gets its name once it is whole, in one step. A query that reads the table before that reads the old one to its end, and if the statement fails, the old one stays.
- **`DROP TABLE [IF EXISTS] [schema.]name`** deletes the table's file.

The names of schemas and tables that the driver makes have letters, digits, `_` and `-` alone, and are kept in small letters.

## Your files

**The driver changes nothing outside the folders that it made.** It reads the files in the database's own folder, and refuses to replace or drop them. It refuses the same in a folder without its mark, and does not make a schema of one that has anything in it. A link to a folder is no schema, wherever it leads.

**In a schema's folder every table is the driver's to replace and drop,** also one whose file you put there. Keep your own files outside it. A link there is replaced or deleted itself, and what it leads to stays.

If the process ends while it writes, the old table stays, and a hidden file or folder may be left, such as `.orders.wcol-123-456`. No query reads it. `DROP SCHEMA` deletes those in the schema, and you may delete one that no running program writes to. After a power cut the newest tables may be damaged, as the driver does not wait for the disk to have them.

## Failures

| ADBC's status | What it means |
|---|---|
| `NOT_IMPLEMENTED` | WCOL does not run this SQL, or read this file, or the driver has not this function, or does not change this table |
| `INVALID_ARGUMENT` | The SQL or the file is wrong, a name is too long for the disk, or a file or folder may not be read |
| `IO` | The machine failed: another try may work |
| `INTERNAL` | A bug in WCOL |
| `NOT_FOUND`, `ALREADY_EXISTS` | A table or schema to drop, or to make |
| `INVALID_STATE` | A schema to drop that has tables |
| `CANCELLED` | The client cancelled it |

A query waits for its first rows before it gives an answer, so most failures come with their status. A failure after that ends the stream, which has only its message.

## Not there

Views, `INSERT`, incremental models and bulk ingest; transactions, as each statement is committed as it ends; parameters, `GetInfo` and statistics; CSV files, Iceberg tables and files in S3. `GetObjects` tells a column's name and place, and `GetTableSchema` its type.
