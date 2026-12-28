"""Files in S3: read by a program that asks for it, and by no other."""

import shutil
import threading
import time
from _thread import interrupt_main
from concurrent.futures import ThreadPoolExecutor

import pytest
import wcol
from matrix import HITS, TINY
from process import within
from s3 import SECRET, serve

COUNT = "SELECT COUNT(*) AS n FROM t"
TOP = "SELECT RegionID, COUNT(*) AS n FROM t GROUP BY RegionID ORDER BY n DESC, RegionID LIMIT 5"
LONG = "SELECT WatchID, URL, Title, Referer FROM t"
THERE = "s3://lake/a b/hits.parquet"
SMALL = "s3://lake/tiny.parquet"


@pytest.fixture
def bucket(monkeypatch):
    with serve() as bucket:
        bucket.only(monkeypatch)
        bucket.files = {"lake/a b/hits.parquet": HITS, "lake/tiny.parquet": TINY}
        yield bucket


def fails(code, message, tables, sql=COUNT, **options):
    with pytest.raises(wcol.WcolError, match=message) as raised:
        list(wcol.query({"t": tables}, sql, **options))
    assert raised.value.code == code
    assert SECRET not in str(raised.value) and "HUSH" not in str(raised.value)


def test_it_is_off_unless_asked_for(bucket):
    url = f"{bucket.settings['AWS_ENDPOINT_URL_S3']}/lake/tiny.parquet?signature=HUSH"
    for name in [SMALL, "S3A://lake/tiny.parquet", url]:
        for tables in [name, [TINY, name]]:
            fails("WCOL_REFUSED", "`s3=True`, in S3", tables)
            with pytest.raises(wcol.WcolError, match="`s3=True`, in S3"):
                wcol.connect({"t": tables}, s3=False)
    assert bucket.asked == []


def test_a_file_in_s3_answers_as_one_here(bucket):
    for sql in (COUNT, TOP):
        assert list(wcol.query({"t": THERE}, sql, s3=True)) == list(wcol.query({"t": HITS}, sql))
    both = {"files": [THERE, HITS], "types": {"EventDate": "DATE"}}
    assert list(wcol.query({"t": both}, COUNT, s3=True)) == [{"n": 1_000_000}]
    joined = "SELECT COUNT(*) AS n FROM t JOIN u ON t.id = u.id"
    assert list(wcol.query({"t": SMALL, "u": TINY}, joined, s3=True)) == [{"n": 8}]


def test_a_url_is_refused_with_it_too(bucket):
    url = f"{bucket.settings['AWS_ENDPOINT_URL_S3']}/lake/tiny.parquet?signature=HUSH"
    fails("WCOL_REFUSED", "a file at a URL is not read.*copy it", url, s3=True)
    fails("WCOL_REFUSED", "a file at a URL is not read.*copy it", [SMALL, url], s3=True)
    assert bucket.asked == []


def test_what_is_not_read_or_written_in_s3_says_what_to_do(bucket):
    fails("WCOL_REFUSED", "CSV.*copy it here first", "s3://lake/a.csv", s3=True)
    fails("WCOL_REFUSED", "name each file", "s3://lake/*.parquet", s3=True)
    with pytest.raises(wcol.WcolError, match="write it here, then copy it") as raised:
        wcol.query({"t": SMALL}, "SELECT id FROM t", s3=True).write_parquet("s3://lake/new.parquet")
    assert raised.value.code == "WCOL_REFUSED"
    assert bucket.asked == []


def test_a_failure_of_s3_says_what_kind_it_is(bucket, monkeypatch):
    fails("WCOL_BAD_INPUT", "s3://lake/none.parquet: .*404", "s3://lake/none.parquet", s3=True)
    # Opened, and another by the time its columns are read.
    bucket.changes_at = len(bucket.asked) + 1
    fails("WCOL_RETRYABLE", "it changed while a query read it", THERE, TOP, s3=True)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ANOTHER")
    fails("WCOL_BAD_INPUT", f"{SMALL}: .*403", SMALL, s3=True)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    fails("WCOL_BAD_INPUT", "set together", SMALL, s3=True)


def test_an_answer_of_a_file_in_s3_is_written_here(bucket, tmp_path):
    to = tmp_path / "out.parquet"
    assert wcol.query({"t": THERE}, TOP, s3=True).write_parquet(to).rows == 5
    assert list(wcol.query({"t": to}, "SELECT * FROM t")) == list(wcol.query({"t": HITS}, TOP))


def test_a_connection_serves_many_threads_and_sees_a_new_file(bucket, tmp_path):
    changing = tmp_path / "changing.parquet"
    shutil.copy(HITS, changing)
    bucket.files["lake/changing.parquet"] = changing
    expected = list(wcol.query({"t": HITS}, TOP))
    with wcol.connect({"t": "s3://lake/changing.parquet", "u": TINY}, s3=True) as db:
        with ThreadPoolExecutor(8) as pool:
            assert list(pool.map(lambda _: list(db.query(TOP)), range(24))) == [expected] * 24
        shutil.copy(TINY, changing)
        assert list(db.query(COUNT)) == [{"n": 8}]
        assert list(db.query("SELECT COUNT(*) AS n FROM u")) == [{"n": 8}]
    with pytest.raises(wcol.WcolError, match="closed"):
        list(db.query(COUNT))


def took(run):
    began = time.monotonic()
    run()
    return time.monotonic() - began


def press_once_it_waits(bucket, pressed):
    assert within(20, bucket.waits)
    pressed.append(time.monotonic())
    interrupt_main()


@pytest.mark.parametrize("answered", [0, 1], ids=["opening", "reading"])
def test_ctrl_c_ends_a_query_that_s3_does_not_answer(bucket, answered):
    bucket.silent_at = answered
    pressed = []
    pressing = threading.Thread(target=press_once_it_waits, args=(bucket, pressed))
    pressing.start()
    with pytest.raises(KeyboardInterrupt):
        list(wcol.query({"t": THERE}, TOP, s3=True))
    assert time.monotonic() - pressed[0] < 2
    pressing.join()


def test_an_answer_left_early_does_not_wait_for_s3(bucket):
    with wcol.connect({"t": [THERE] * 8}, threads=2, s3=True) as db:
        rows = iter(db.query(LONG))
        next(rows)
        bucket.silent()
        # It reads ahead of its reader, but not to its end.
        assert within(20, lambda: next(rows) and bucket.waits(), every=0)
        assert took(rows.close) < 2
        # The next query is not of the one that ended.
        bucket.silent_at = None
        assert list(db.query("SELECT COUNT(*) AS n FROM t")) == [{"n": 4_000_000}]


def test_a_connection_closes_while_s3_does_not_answer(bucket):
    bucket.silent()
    db = wcol.connect({"t": SMALL}, s3=True)
    pool = ThreadPoolExecutor(1)
    asking = pool.submit(lambda: list(db.query(COUNT)))
    assert within(20, bucket.waits)
    assert took(db.close) < 2
    assert not asking.done()
    bucket.silent_at = None
    bucket.ended.set()
    assert asking.result(20) == [{"n": 8}]
    pool.shutdown()
