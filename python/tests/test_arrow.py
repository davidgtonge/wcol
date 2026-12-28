"""An answer as Arrow, in the libraries that read it."""

import decimal
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timezone
from decimal import Decimal

import duckdb
import matrix
import pandas
import polars
import pyarrow
import pyarrow.parquet
import pytest
import wcol
from _thread import interrupt_main
from matrix import HITS, TINY, TYPES
from process import assert_quiet, held, threads
from test_values import EVERY_TYPE

COUNT = "SELECT COUNT(*) AS n FROM t"
LONG = "SELECT WatchID, URL, Title, Referer FROM t"
EVERY = f"SELECT {', '.join(EVERY_TYPE)} FROM t ORDER BY i"


def ask(sql, table=TYPES, **options):
    return wcol.query({"t": table}, sql, **options)


def tuples(table):
    return list(zip(*(column.to_pylist() for column in table.columns)))


def with_dates_as_text(table):
    """`table`, its dates and timestamps as DuckDB writes them, which reads Arrow's own integers:
    Python cannot hold them all."""
    with duckdb.connect(config={"TimeZone": "UTC"}) as db:
        for at, (field, column) in enumerate(zip(table.schema, table.columns)):
            if pyarrow.types.is_date(field.type) or pyarrow.types.is_timestamp(field.type):
                dates = db.from_arrow(pyarrow.table({"d": column}))
                text = dates.project("d::VARCHAR AS d").to_arrow_table().column("d")
                table = table.set_column(at, field.name, text)
    return table


def test_every_answer_is_duckdbs():
    matrix.check(lambda answer: tuples(with_dates_as_text(pyarrow.table(answer))))


def test_every_library_reads_every_type():
    theirs = duckdb.sql(EVERY.replace("FROM t", f"FROM '{TYPES}'"))
    expected = theirs.fetchall()
    assert expected[1] == tuple(EVERY_TYPE.values())

    rows = [tuple(row.values()) for row in ask(EVERY)]
    assert rows == expected
    assert [[type(value) for value in row] for row in rows] == [
        [type(value) for value in row] for row in expected
    ]
    assert tuples(pyarrow.table(ask(EVERY))) == expected

    answer = ask(EVERY)
    assert duckdb.sql("SELECT * FROM answer").fetchall() == expected
    # Polars and pandas have no type for a UUID, and get its bytes.
    plain = [(*row[:-1], row[-1] and row[-1].bytes) for row in expected]
    assert polars.DataFrame(ask(EVERY)).rows() == plain
    frame = pandas.DataFrame.from_arrow(ask(EVERY))
    assert list(frame.columns) == list(EVERY_TYPE)
    assert frame["i8"].dropna().tolist() == [row[0] for row in expected if row[0] is not None]


def test_an_answer_of_no_rows_has_its_columns():
    table = pyarrow.table(ask("SELECT i64, s, d FROM t WHERE i8 > 1000"))
    assert table.num_rows == 0
    assert table.schema.names == ["i64", "s", "d"]
    assert table.schema.types == [pyarrow.int64(), pyarrow.string(), pyarrow.date32()]


def test_columns_of_one_name_stay_as_they_are():
    table = pyarrow.table(ask("SELECT id AS a, n AS a FROM t", TINY))
    assert table.schema.names == ["a", "a"]


def test_an_answer_is_read_once():
    answer = ask(COUNT)
    schema = pyarrow.schema(answer)
    assert pyarrow.schema(answer) == schema
    assert pyarrow.table(answer).schema == schema
    for read in (pyarrow.schema, pyarrow.table, list):
        with pytest.raises(RuntimeError, match="read before"):
            read(answer)


def test_an_answer_streams_and_ends_with_its_reader():
    idle = threads()
    before, most, rows = held(), 0, 0
    reader = pyarrow.RecordBatchReader.from_stream(ask(LONG, [HITS] * 8, threads=2, memory=2**29))
    for n, batch in enumerate(reader):
        rows += batch.num_rows
        if n % 100 == 0:
            most = max(most, held())
    assert rows == 4_000_000
    assert most - before < 1024, f"{most} MiB, {before} before"

    reader = pyarrow.RecordBatchReader.from_stream(ask(LONG, HITS))
    reader.read_next_batch()
    reader.close()
    assert_quiet(idle)


def test_a_connections_turn_ends_with_the_reader():
    db = wcol.connect({"t": HITS})
    reader = pyarrow.RecordBatchReader.from_stream(db.query(LONG))
    with pytest.raises(RuntimeError, match="still reading another answer"):
        pyarrow.table(db.query(COUNT))
    reader.close()
    assert pyarrow.table(db.query(COUNT)).to_pylist() == [{"n": 500_000}]
    # Read to its end, but still named.
    reader = pyarrow.RecordBatchReader.from_stream(db.query(LONG))
    assert reader.read_all().num_rows == 500_000
    assert polars.DataFrame(db.query(COUNT)).rows() == [(500_000,)]


def test_an_answer_may_be_read_on_another_thread():
    reader = pyarrow.RecordBatchReader.from_stream(ask(LONG, HITS))
    with ThreadPoolExecutor(1) as pool:
        assert pool.submit(reader.read_all).result().num_rows == 500_000
        assert pool.submit(polars.DataFrame, ask(LONG, HITS)).result().height == 500_000


def test_what_fails_at_once_is_our_own_error():
    for read in (pyarrow.table, pyarrow.schema, polars.DataFrame, pandas.DataFrame.from_arrow):
        with pytest.raises(wcol.WcolError) as raised:
            read(ask("SELECT nope FROM t"))
        assert raised.value.code == "WCOL_BAD_INPUT"


def test_what_fails_later_is_the_readers_error_with_our_code(tmp_path):
    path = tmp_path / "damaged.parquet"
    text = pyarrow.table({"s": [f"{n} " * 20 for n in range(200_000)]})
    pyarrow.parquet.write_table(text, path, row_group_size=20_000, use_dictionary=False)
    last = pyarrow.parquet.ParquetFile(path).metadata.row_group(9).column(0)
    with path.open("r+b") as file:
        file.seek(last.data_page_offset)
        file.write(b"\xff" * 1000)

    reader = pyarrow.RecordBatchReader.from_stream(ask("SELECT s FROM t", path, threads=1))
    assert reader.read_next_batch().num_rows > 0
    with pytest.raises(pyarrow.ArrowInvalid, match="WCOL_BAD_INPUT: "):
        reader.read_all()
    rows = iter(ask("SELECT s FROM t", path, threads=1))
    assert next(rows) == {"s": "0 " * 20}
    with pytest.raises(wcol.WcolError) as raised:
        list(rows)
    assert raised.value.code == "WCOL_BAD_INPUT"


def test_ctrl_c_stops_a_reader():
    """The reader raises an error of its own, which a program may catch: Ctrl-C comes all the same."""
    idle = threads()

    def read():
        try:
            pyarrow.table(ask(LONG, [HITS] * 32))
        except pyarrow.ArrowInvalid as error:
            assert "KeyboardInterrupt" in str(error)
        for _ in range(100):
            threading.Event().wait(0.01)

    threading.Timer(0.5, interrupt_main).start()
    with pytest.raises(KeyboardInterrupt):
        read()
    assert_quiet(idle)


def test_python_refuses_the_values_it_cannot_hold(tmp_path):
    """Arrow has each of them, and a value that is not one is read."""
    path = tmp_path / "wide.parquet"
    micros = pyarrow.timestamp("us")
    columns = {
        "d": pyarrow.array([19_000, 3_000_000], pyarrow.int32()).cast(pyarrow.date32()),
        "bc": pyarrow.array([-719_162, -719_163], pyarrow.int32()).cast(pyarrow.date32()),
        "ts": pyarrow.array([-1, 2**58], pyarrow.int64()).cast(micros),
        "ns": pyarrow.array([-1_000, 1_001], pyarrow.int64()).cast(pyarrow.timestamp("ns")),
        "utc": pyarrow.array([0, 2**58], pyarrow.int64()).cast(pyarrow.timestamp("us", "UTC")),
        "midnight": pyarrow.array([1, 86_400_000_000], pyarrow.int64()).cast(pyarrow.time64("us")),
    }
    pyarrow.parquet.write_table(pyarrow.table(columns), path)
    held = {
        "d": date(2022, 1, 8),
        "bc": date(1, 1, 1),
        "ts": datetime(1969, 12, 31, 23, 59, 59, 999999),
        "ns": datetime(1969, 12, 31, 23, 59, 59, 999999),
        "utc": datetime(1970, 1, 1, tzinfo=timezone.utc),
        "midnight": time(0, 0, 0, 1),
    }
    for name, value in held.items():
        rows = iter(ask(f"SELECT {name} FROM t LIMIT 1", path))
        assert next(rows) == {name: value}
        with pytest.raises(wcol.WcolError, match=f"^column {name}: .* Arrow") as raised:
            list(ask(f"SELECT {name} FROM t", path))
        assert raised.value.code == "WCOL_REFUSED"
        assert pyarrow.table(ask(f"SELECT {name} FROM t", path)).num_rows == 2


def test_a_decimal_is_an_int_if_its_type_has_no_fraction(tmp_path):
    path = tmp_path / "decimals.parquet"
    whole = [Decimal(7), None, Decimal(-(10**18) + 1)]
    with decimal.localcontext(prec=5):
        columns = {
            "whole": pyarrow.array(whole, pyarrow.decimal128(18, 0)),
            "tenths": pyarrow.array([Decimal(7), None, Decimal("-0.1")], pyarrow.decimal128(18, 1)),
        }
        pyarrow.parquet.write_table(pyarrow.table(columns), path, store_decimal_as_integer=True)
        rows = list(ask("SELECT whole, tenths FROM t", path))
    assert [row["whole"] for row in rows] == [7, None, -(10**18) + 1]
    assert [type(row["whole"]) for row in rows] == [int, type(None), int]
    assert [str(row["tenths"]) for row in rows] == ["7.0", "None", "-0.1"]
