"""How a query runs, stops and fails, and what it leaves behind: nothing."""

import multiprocessing
import pickle
import signal
import subprocess
import sys
import threading
import time
from _thread import interrupt_main
from concurrent.futures import ThreadPoolExecutor

import pytest
import wcol
from matrix import HITS, ROOT, TINY
from process import assert_quiet, held, parquet_files, threads, within

COUNT = "SELECT COUNT(*) AS n FROM t"
# Half a million rows of text, which take their time.
LONG = "SELECT WatchID, URL, Title, Referer FROM t"
# Runs for a while before it has a row to give.
SLOW = "SELECT URL, Title, WatchID, COUNT(*) AS n FROM t GROUP BY URL, Title, WatchID ORDER BY n LIMIT 1"


def ask(sql, table=HITS, **options):
    return wcol.query({"t": table}, sql, **options)


def fails(sql, code, message, table=TINY, **options):
    with pytest.raises(wcol.WcolError, match=message) as raised:
        list(ask(sql, table, **options))
    assert raised.value.code == code


def test_a_failure_says_what_kind_it_is():
    fails("SELECT nope FROM t", "WCOL_BAD_INPUT", 'unknown column "nope"')
    fails("SELECT FROM WHERE", "WCOL_REFUSED", ".")
    fails("SELECT COUNT(*) FROM t WHERE x = 'y", "WCOL_BAD_INPUT", "invalid sql: unterminated string literal at 33")
    fails(COUNT, "WCOL_BAD_INPUT", r"^none\.parquet: ", table="none.parquet")
    fails(COUNT, "WCOL_BAD_INPUT", "not a Parquet file", table=ROOT / "README.md")
    fails(LONG, "WCOL_REFUSED", "limit is 1048576", table=HITS, memory=2**20)


def test_a_failure_can_be_sent_to_another_process():
    with pytest.raises(wcol.WcolError) as raised:
        list(ask("SELECT nope FROM t"))
    sent = pickle.loads(pickle.dumps(raised.value))
    assert (type(sent), str(sent), sent.code) == (
        wcol.WcolError,
        str(raised.value),
        "WCOL_BAD_INPUT",
    )


def test_what_cannot_be_asked_is_refused_at_once():
    with pytest.raises(ValueError, match="at least one table"):
        wcol.query({}, COUNT)
    for wrong in (0, -1, 1.5, "4"):
        with pytest.raises(ValueError, match="threads"):
            ask(COUNT, threads=wrong)
        with pytest.raises(ValueError, match="memory"):
            ask(COUNT, memory=wrong)
    with pytest.raises(TypeError, match="SQL"):
        ask(None)


def test_nothing_runs_until_the_answer_is_read_and_it_is_read_once():
    ask("not SQL", "none.parquet")
    answer = ask(COUNT, TINY)
    rows = iter(answer)
    assert next(rows) == {"n": 8}
    with pytest.raises(RuntimeError, match="read before"):
        next(iter(answer))


def test_every_number_of_threads_and_little_memory_give_the_same_answer():
    sql = "SELECT URL, COUNT(*) AS n FROM t GROUP BY URL ORDER BY n DESC, URL LIMIT 20"
    limits = [(1, None), (2, 2**27), (16, 2**31)]
    answers = [list(ask(sql, threads=threads, memory=memory)) for threads, memory in limits]
    assert len(answers[0]) == 20
    assert answers[0] == answers[1] == answers[2]


def test_a_reader_that_ends_early_ends_the_query():
    idle = threads()
    for row in ask(LONG):
        assert row["URL"] is not None
        break
    assert_quiet(idle)

    rows = iter(ask(LONG))
    next(rows)
    rows.close()
    assert_quiet(idle)

    named = iter(ask(LONG))
    next(named)
    assert parquet_files() != 0
    del named
    assert_quiet(idle)


def test_an_answer_that_is_not_read_leaves_nothing():
    idle = threads()
    answer = ask(LONG)
    assert answer.__arrow_c_schema__()
    del answer
    capsule = ask(LONG).__arrow_c_stream__()
    assert parquet_files() != 0
    del capsule
    assert_quiet(idle)


def test_a_large_answer_streams():
    # All of it is 1.5 GiB.
    before, most, rows = held(), 0, 0
    for row in ask(LONG, [HITS] * 8, threads=2, memory=2**29):
        rows += 1
        if rows % 200_000 == 0:
            most = max(most, held())
    assert rows == 4_000_000
    assert most - before < 1024, f"{most} MiB, {before} before"


def interrupted(run, after):
    """Ctrl-C comes while `run` runs: how many seconds until it has raised."""
    pressed = []

    def press():
        pressed.append(time.monotonic())
        interrupt_main()

    timer = threading.Timer(after, press)
    timer.start()
    with pytest.raises(KeyboardInterrupt):
        run()
        timer.join()
        time.sleep(1)
    return time.monotonic() - pressed[0]


@pytest.mark.parametrize("sql", [LONG, SLOW])
def test_ctrl_c_stops_a_query(sql):
    idle = threads()

    def run():
        for _ in ask(sql, [HITS] * 32):
            pass

    assert interrupted(run, 0.3) < 2
    assert_quiet(idle)
    assert list(ask(COUNT, TINY)) == [{"n": 8}]


def test_ctrl_c_stops_the_wait_for_a_turn():
    db = wcol.connect({"t": HITS})
    reading, leave = threading.Event(), threading.Event()

    def other():
        rows = iter(db.query(LONG))
        next(rows)
        reading.set()
        leave.wait()
        rows.close()

    with ThreadPoolExecutor(1) as pool:
        ended = pool.submit(other)
        reading.wait()
        assert interrupted(lambda: list(db.query(COUNT)), 0.2) < 2
        leave.set()
        ended.result()
    assert list(db.query(COUNT)) == [{"n": 500_000}]


def test_other_threads_run_while_a_query_does():
    ticks = []
    ended = threading.Event()

    def tick():
        while not ended.wait(0.001):
            ticks.append(time.monotonic())

    ticking = threading.Thread(target=tick)
    ticking.start()
    began = time.monotonic()
    list(ask(SLOW, [HITS] * 8))
    ran = time.monotonic() - began
    ended.set()
    ticking.join()
    gaps = [b - a for a, b in zip(ticks, ticks[1:])]
    assert max(gaps) < max(0.25, ran / 2), f"{max(gaps):.3f} s without a tick, of {ran:.3f} s"


def test_queries_of_many_threads_run_at_once():
    def count(n):
        [row] = ask(f"SELECT COUNT(*) AS n, SUM(id) AS s FROM t WHERE id > {n % 8}", TINY)
        return row["n"]

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(count, range(200))) == [8 - n % 8 for n in range(200)]


def test_a_thread_that_ends_may_be_the_first_to_import():
    # A new thread often gets the number of the one that ended last, which crashed mimalloc 3.3.
    program = f"""
import threading

def ask():
    import wcol
    [row] = wcol.query({{"t": {str(TINY)!r}}}, "SELECT COUNT(*) AS n FROM t")
    print(row["n"])

for _ in range(5):
    thread = threading.Thread(target=ask)
    thread.start()
    thread.join()
"""
    ran = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=60)
    assert (ran.returncode, ran.stdout.split()) == (0, ["8"] * 5), ran.stderr


def test_a_process_at_rest_gives_back_what_queries_freed():
    sql = "SELECT URL, WatchID, COUNT(*) AS n FROM t GROUP BY URL, WatchID ORDER BY n DESC, WatchID LIMIT 3"
    assert list(ask(COUNT, TINY)) == [{"n": 8}]
    before = held()
    for _ in range(3):
        assert len(list(ask(sql, memory=2**30))) == 3
    assert within(10, lambda: held() - before < 100), f"{held()} MiB, {before} before"


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux forks by custom")
def test_a_forked_process_runs_queries_and_gives_back_what_they_freed():
    # So that the fork comes while a thread, which the child does not have, waits for the rest.
    assert list(ask(COUNT, TINY)) == [{"n": 8}]
    fork = multiprocessing.get_context("fork")
    child = fork.Process(target=test_a_process_at_rest_gives_back_what_queries_freed)
    child.start()
    child.join(60)
    assert child.exitcode == 0


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux forks by custom")
def test_a_process_forked_while_memory_goes_back_can_give_back_its_own():
    sql = "SELECT URL, WatchID, COUNT(*) AS n FROM t GROUP BY URL, WatchID ORDER BY n DESC, WatchID LIMIT 3"
    fork = multiprocessing.get_context("fork")
    child = fork.Process(target=test_a_process_at_rest_gives_back_what_queries_freed)
    list(ask(sql, memory=2**30))
    most = held()
    # The fork is to come between the first page that goes back and the last.
    assert within(10, lambda: held() < most - 4, every=0)
    child.start()
    child.join(60)
    assert child.exitcode == 0


def test_a_signal_handler_that_raises_ends_the_query_with_what_it_raised():
    class Enough(Exception):
        pass

    def enough(*_):
        raise Enough

    was = signal.signal(signal.SIGINT, enough)
    try:
        threading.Timer(0.2, interrupt_main).start()
        with pytest.raises(Enough):
            list(ask(SLOW, [HITS] * 32))
    finally:
        signal.signal(signal.SIGINT, was)
