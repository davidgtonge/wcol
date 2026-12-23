"""A connection: its turns, its files, and its end."""

import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import wcol
from matrix import HITS, TINY, TYPES
from process import assert_quiet, threads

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
    # The one being read is read to its end.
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
