"""The library as Python's ADBC driver manager loads it, from the path given (`adbc.yml`)."""

import shutil
import sys
import tempfile
import threading
from pathlib import Path

import adbc_driver_manager.dbapi as adbc
from adbc_driver_manager import AdbcStatusCode

LIBRARY = sys.argv[1]
FIXTURES = Path(__file__).parents[3] / "tests/fixtures"


def connect(folder):
    return adbc.connect(driver=LIBRARY, db_kwargs={"uri": str(folder)}, autocommit=True)


def rows(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def status(run):
    """The status, and the words, of the error that `run` raises."""
    try:
        run()
    except adbc.Error as error:
        print(type(error).__name__, error)
        return error.status_code, str(error)
    raise AssertionError("no error")


def makes_a_table(folder):
    with connect(folder) as connection:
        rows(connection, "CREATE SCHEMA main")
        rows(connection, "CREATE SCHEMA other")
        assert rows(connection, "CREATE TABLE made AS SELECT a, b FROM flat WHERE e <= 3") == []
        assert rows(connection, "SELECT a, b FROM main.made ORDER BY b, a") == [(3, "aa"), (10, "aa"), (None, "bb")]
        assert connection.adbc_get_table_schema("made", db_schema_filter="main").names == ["a", "b"]
        code, _ = status(lambda: rows(connection, "CREATE TABLE made AS SELECT a FROM flat"))
        assert code == AdbcStatusCode.ALREADY_EXISTS
        rows(connection, "CREATE TABLE other.made AS SELECT MAX(a) AS a FROM made")
        joined = "SELECT m.b FROM main.made m JOIN other.made o ON m.a = o.a"
        assert rows(connection, joined) == [("aa",)]
        assert connection.adbc_current_db_schema == "main"
        connection.adbc_current_db_schema = "other"
        assert rows(connection, "SELECT a FROM made") == [(10,)]
        listed = connection.adbc_get_objects(depth="tables").read_all().to_pylist()
        tables = {
            schema["db_schema_name"]: [table["table_name"] for table in schema["db_schema_tables"]]
            for schema in listed[0]["catalog_db_schemas"]
        }
        assert tables == {None: ["endless", "flat"], "main": ["made"], "other": ["made"]}
        for sql in ("DROP TABLE main.made", "DROP TABLE made", "DROP SCHEMA main", "DROP SCHEMA other"):
            rows(connection, sql)
    assert sorted(path.name for path in folder.iterdir()) == ["endless.parquet", "flat.parquet"]


def leaves_a_persons_file(folder):
    before = (folder / "flat.parquet").read_bytes()
    with connect(folder) as connection:
        for sql in ("DROP TABLE flat", 'CREATE OR REPLACE TABLE "../flat" AS SELECT a FROM flat'):
            code, _ = status(lambda: rows(connection, sql))
            assert code == AdbcStatusCode.NOT_IMPLEMENTED
    assert (folder / "flat.parquet").read_bytes() == before


def fails_with_its_status(folder):
    with connect(folder) as connection:
        code, words = status(lambda: rows(connection, "SELECT nope FROM flat"))
        assert code == AdbcStatusCode.INVALID_ARGUMENT and "nope" in words
        code, words = status(lambda: rows(connection, "CREATE VIEW v AS SELECT a FROM flat"))
        assert code == AdbcStatusCode.NOT_IMPLEMENTED and "CREATE [OR REPLACE] TABLE" in words


def is_cancelled(folder):
    """A query of 28 billion rows, by another thread, before its first."""
    with connect(folder) as connection, connection.cursor() as cursor:
        cancel = threading.Timer(1, cursor.adbc_cancel)
        cancel.start()
        endless = "SELECT v + 1 AS w, SUM(v * 3) FROM endless GROUP BY v + 1"
        code, _ = status(lambda: cursor.execute(endless))
        cancel.join()
        assert code == AdbcStatusCode.CANCELLED


with tempfile.TemporaryDirectory() as folder:
    folder = Path(folder)
    shutil.copy(FIXTURES / "flat.parquet", folder / "flat.parquet")
    shutil.copy(FIXTURES / "rows/billions_of_rows.parquet", folder / "endless.parquet")
    # The second round is after everything of the first is closed.
    for _ in range(2):
        for test in (makes_a_table, leaves_a_persons_file, fails_with_its_status, is_cancelled):
            test(folder)
            print(test.__name__, "ok")
