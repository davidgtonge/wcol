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
        assert rows(connection, "CREATE TABLE made AS SELECT a, b FROM flat WHERE e <= 3") == []
        assert rows(connection, "SELECT a, b FROM made ORDER BY b, a") == [(3, "aa"), (10, "aa"), (None, "bb")]
        assert connection.adbc_get_table_schema("made").names == ["a", "b"]
        code, _ = status(lambda: rows(connection, "CREATE TABLE made AS SELECT a FROM flat"))
        assert code == AdbcStatusCode.ALREADY_EXISTS
        rows(connection, "DROP TABLE made")
    assert not (folder / "made.parquet").exists()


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
        for test in (makes_a_table, fails_with_its_status, is_cancelled):
            test(folder)
            print(test.__name__, "ok")
