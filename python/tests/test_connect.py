"""A connection: its turns, its files, and its end."""

import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import wcol
from matrix import HITS, TINY, TYPES
from process import assert_quiet, parquet_files, threads, within

COUNT = "SELECT COUNT(*) AS n FROM t"
LONG = "SELECT WatchID, URL, Title, Referer FROM t"


def test_queries_of_many_threads_take_turns():
    db = wcol.connect({"t": HITS})
    running, most = 0, 0

    def run(n):
        nonlocal running, most
        rows = iter(db.query(f"SELECT {n} AS n, URL FROM t LIMIT 5000"))
        first = next(rows)
        # From its first row to its last no other query of the connection runs.
        running += 1
        most = max(most, running)
        time.sleep(0.005)
        running -= 1
        return first["n"], 1 + sum(1 for _ in rows)

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(run, range(24))) == [(n, 5000) for n in range(24)]
    assert most == 1


def test_a_thread_that_leaves_an_answer_half_read_may_ask_again():
    db = wcol.connect({"t": HITS})
    answer = db.query(LONG)
    for _ in answer:
        break
    assert list(db.query(COUNT)) == [{"n": 500_000}]
    for _ in db.query(LONG):
        break
    assert list(db.query(COUNT)) == [{"n": 500_000}]


def test_a_thread_in_the_middle_of_an_answer_is_told_so():
    db = wcol.connect({"t": HITS})
    rows = iter(db.query(LONG))
    next(rows)
    unread = db.query(COUNT)
    with pytest.raises(RuntimeError, match="still reading another answer"):
        list(unread)
    # Another thread waits, as this one can still end what it reads.
    with ThreadPoolExecutor(1) as pool:
        waiting = pool.submit(lambda: list(db.query(COUNT)))
        time.sleep(0.1)
        assert not waiting.done()
        rows.close()
        assert waiting.result(20) == [{"n": 500_000}]
    # What was refused did not run, and can.
    assert list(unread) == [{"n": 500_000}]


def test_a_query_that_fails_lets_the_next_one_run():
    db = wcol.connect({"t": TINY})
    for _ in range(3):
        with pytest.raises(wcol.WcolError):
            list(db.query("SELECT nope FROM t"))
        assert list(db.query(COUNT)) == [{"n": 8}]


def test_it_takes_no_query_once_it_is_closed():
    idle = threads()
    with wcol.connect({"t": HITS, "u": TINY}) as db:
        assert list(db.query("SELECT COUNT(*) AS n FROM u")) == [{"n": 8}]
        unread = db.query(COUNT)
        reading = iter(db.query(LONG))
        next(reading)
    for answer in (unread, db.query(COUNT)):
        with pytest.raises(wcol.WcolError, match="^The connection is closed.$") as raised:
            list(answer)
        assert raised.value.code == "WCOL_CLOSED"
    # The one being read is read to its end, and then the files close.
    assert sum(1 for _ in reading) == 499_999
    db.close()
    assert_quiet(idle)


def test_a_query_that_waits_as_the_connection_closes_still_runs():
    db = wcol.connect({"t": HITS})
    rows = iter(db.query(LONG))
    next(rows)
    with ThreadPoolExecutor(1) as pool:
        waiting = pool.submit(lambda: list(db.query(COUNT)))
        time.sleep(0.1)
        db.close()
        rows.close()
        assert waiting.result(20) == [{"n": 500_000}]
    assert not parquet_files()


def test_its_files_stay_open_between_queries_and_no_thread_does():
    idle = threads()
    db = wcol.connect({"t": HITS, "u": [TINY, TINY]})
    assert not parquet_files()
    assert list(db.query(COUNT)) == [{"n": 500_000}]
    assert parquet_files() in (3, None)
    assert within(5, lambda: threads() <= idle)
    db.close()
    assert not parquet_files()
    # One that is forgotten open closes them too.
    list(wcol.connect({"t": TINY}).query(COUNT))
    assert not parquet_files()


def test_a_query_that_failed_holds_no_file():
    answer = wcol.query({"t": TINY}, "SELECT nope FROM t")
    with pytest.raises(wcol.WcolError):
        list(answer)
    assert not parquet_files()
    with wcol.connect({"t": TINY}) as db:
        with pytest.raises(wcol.WcolError):
            list(db.query("SELECT nope FROM t"))
        assert not parquet_files()
        assert len(list(db.query("SELECT * FROM t"))) > 0


def test_a_file_written_to_while_a_query_reads_it_fails_the_query(tmp_path):
    path = tmp_path / "read.parquet"
    shutil.copyfile(HITS, path)
    with wcol.connect({"t": path}) as db:
        for answer in (db.query(LONG), wcol.query({"t": path}, LONG)):
            rows = iter(answer)
            next(rows)
            # The bytes it had, which no query can know.
            path.write_bytes(HITS.read_bytes())
            with pytest.raises(wcol.WcolError, match="it changed while a query read it") as raised:
                list(rows)
            assert raised.value.code == "WCOL_RETRYABLE"


def test_a_query_reads_the_files_as_they_are_when_it_starts(tmp_path):
    path = tmp_path / "changes.parquet"
    shutil.copyfile(TINY, path)
    db = wcol.connect({"t": path})
    assert list(db.query(COUNT)) == [{"n": 8}]
    shutil.copyfile(TYPES, path)
    assert list(db.query(COUNT)) == [{"n": 40}]
    path.write_bytes(b"PAR1")
    with pytest.raises(wcol.WcolError, match="changes.parquet") as raised:
        list(db.query(COUNT))
    assert raised.value.code == "WCOL_BAD_INPUT"


def test_what_cannot_be_asked_is_refused_at_once():
    with pytest.raises(ValueError, match="at least one table"):
        wcol.connect({})
    with pytest.raises(ValueError, match="memory"):
        wcol.connect({"t": TINY}, memory=0)
    with pytest.raises(TypeError, match="SQL"):
        wcol.connect({"t": TINY}).query(None)
