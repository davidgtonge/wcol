"""An answer written to disk as Parquet: whole, or not there."""

import subprocess
import sys
import threading
from _thread import interrupt_main
from concurrent.futures import ThreadPoolExecutor

import pytest
import wcol
from matrix import HITS, TINY
from process import assert_quiet, threads

# Half a million rows, sorted, so that the parts of a folder are in order too.
SORTED = "SELECT WatchID, URL FROM t ORDER BY WatchID, URL"
# Runs for a while before it has a row to give.
GROUPED = "SELECT URL, Title, WatchID, COUNT(*) AS n FROM t GROUP BY URL, Title, WatchID"
# All columns of four million rows.
LONG = "SELECT * FROM t"


def rows(files, sql):
    # On one thread, which reads them in order.
    return [tuple(row.values()) for row in wcol.query({"t": files}, sql, threads=1)]


def names(folder):
    return sorted(path.name for path in folder.iterdir())


def test_a_file_holds_the_answer(tmp_path):
    to = tmp_path / "out.parquet"
    written = wcol.query({"t": HITS}, SORTED).write_parquet(to)
    assert written == (500_000, to.stat().st_size, 1)
    assert (written.rows, written.files) == (500_000, 1)
    assert rows(to, "SELECT * FROM t") == rows(HITS, SORTED)
    assert names(tmp_path) == ["out.parquet"]


def test_a_name_that_ends_in_a_slash_is_a_folder(tmp_path):
    sql = "SELECT WatchID, URL FROM t WHERE WatchID > 0"
    written = wcol.query({"t": HITS}, sql, threads=4).write_parquet(f"{tmp_path}/out/")
    parts = sorted((tmp_path / "out").iterdir())
    assert written.files == len(parts) > 1
    assert written.bytes == sum(part.stat().st_size for part in parts)
    count = "SELECT COUNT(*), SUM(WatchID) FROM t"
    assert rows(parts, count) == rows(HITS, f"{count} WHERE WatchID > 0")
    assert names(tmp_path) == ["out"]


def test_an_answer_of_no_rows_keeps_its_columns_and_their_types(tmp_path):
    to = tmp_path / "none.parquet"
    none = "SELECT WatchID, URL, WatchID + 0.5 AS half FROM t WHERE WatchID = 0 AND URL = 'x'"
    assert wcol.query({"t": HITS}, none).write_parquet(to).rows == 0
    answer = wcol.query({"t": to}, "SELECT * FROM t WHERE URL = 'x' AND half > 1.5")
    assert answer.columns == ["WatchID", "URL", "half"]
    assert list(answer) == []


def test_a_process_ends_while_its_threads_write(tmp_path):
    # Its last collection of garbage takes a while, as that of a process with much loaded does. Not
    # by `time.sleep`, which on Windows waits for an event that is closed by then.
    program = """
import gc, sys, threading, time, wcol

source, to, sql = sys.argv[1:]

def write(n):
    wcol.query({"t": [source] * 8}, sql).write_parquet(f"{to}/{n}/")

for n in range(4):
    threading.Thread(target=write, args=(n,), daemon=True).start()
time.sleep(0.2)
held = threading.Lock()
held.acquire()
gc.callbacks.append(lambda *_, held=held: held.acquire(timeout=0.2))
"""
    for run in range(4):
        # Of its own, as an answer may be written before the end, and is not replaced.
        to = tmp_path / str(run)
        to.mkdir()
        command = [sys.executable, "-c", program, HITS, to, GROUPED]
        ran = subprocess.run(command, capture_output=True, text=True, timeout=60)
        assert (ran.returncode, ran.stderr) == (0, "")


def test_columns_are_named_as_a_rows_are_and_leave_the_answer_to_be_read():
    answer = wcol.query({"t": TINY}, "SELECT id AS a, id AS a FROM t LIMIT 1")
    assert answer.columns == ["a", "a:1"]
    assert [list(row) for row in answer] == [["a", "a:1"]]


def test_nothing_is_replaced_and_a_failure_leaves_nothing(tmp_path):
    to = tmp_path / "out.parquet"
    to.write_text("mine")
    for sql, name, message in [
        ("SELECT id FROM t", to, "exists, and an export replaces nothing"),
        ("SELECT id FROM t", tmp_path / "no" / "out.parquet", "the folder it goes in does not exist"),
        ("SELECT nope FROM t", tmp_path / "new.parquet", 'unknown column "nope"'),
    ]:
        with pytest.raises(wcol.WcolError, match=message) as raised:
            wcol.query({"t": TINY}, sql).write_parquet(name)
        assert raised.value.code == "WCOL_BAD_INPUT"
    assert to.read_text() == "mine"
    assert names(tmp_path) == ["out.parquet"]


def test_an_answer_is_written_or_read_and_not_both(tmp_path):
    written = wcol.query({"t": TINY}, "SELECT id FROM t")
    written.write_parquet(tmp_path / "a.parquet")
    begun = wcol.query({"t": TINY}, "SELECT id FROM t")
    assert begun.columns == ["id"]
    for answer in (written, begun):
        with pytest.raises(RuntimeError, match="read before"):
            answer.write_parquet(tmp_path / "b.parquet")
    assert len(list(begun)) == 8


def test_a_connections_answers_are_written_one_at_a_time_from_any_thread(tmp_path):
    with wcol.connect({"t": TINY}) as db, ThreadPoolExecutor(4) as pool:
        write = lambda n: db.query(f"SELECT id FROM t WHERE id > {n}").write_parquet(tmp_path / f"{n}.parquet")
        assert [written.rows for written in pool.map(write, range(8))] == list(range(8, 0, -1))
        reading = iter(db.query("SELECT id FROM t"))
        next(reading)
        with pytest.raises(RuntimeError, match="still reading another answer"):
            write(9)
    assert len(names(tmp_path)) == 8


@pytest.mark.parametrize("name", ["out.parquet", "out/"])
def test_ctrl_c_as_parts_are_written_leaves_nothing(tmp_path, name):
    idle = threads()

    def press():
        # Once a part has rows in it.
        while not any(part.stat().st_size for part in tmp_path.glob(".out*/*")):
            pass
        interrupt_main()

    pressing = threading.Thread(target=press)
    pressing.start()
    with pytest.raises(KeyboardInterrupt):
        wcol.query({"t": [HITS] * 8}, LONG).write_parquet(f"{tmp_path}/{name}")
    pressing.join()
    assert names(tmp_path) == []
    assert_quiet(idle)


@pytest.mark.parametrize("to", ["s3://bucket/out.parquet", "https://example.com/out/?signature=x"])
def test_an_answer_is_written_only_to_this_machine(to, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(wcol.WcolError, match="to this machine only, not to S3 or a URL: ") as raised:
        wcol.query({"t": TINY}, "SELECT id FROM t").write_parquet(to)
    assert raised.value.code == "WCOL_REFUSED"
    assert names(tmp_path) == []
