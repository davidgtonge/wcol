"""Writes the fixtures: `.vortex` files by the official library, and for each a `.digests` file of
what DuckDB reads from the same rows in Parquet, which is kept for some. The Vortex library is used only here.

    python3 -m venv venv && venv/bin/pip install vortex-data==0.99.0 duckdb==2.0.1 pyarrow
    venv/bin/python make.py                          # the fixtures, beside this script
    venv/bin/python make.py digests file.parquet     # the digests of any Parquet file
"""

import decimal
import pathlib
import random
import struct
import sys
import tempfile
import zlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

EDITION = "core2026.08.1"
ROWS = 10_000
# Digits enough for any decimal.
WIDE = decimal.Context(prec=80)


def text_of(value, kind):
    """A value as `tests/support` writes it."""
    if value is None:
        return b"\\N\n"
    if kind == "FLOAT":
        return struct.pack("<f", value).hex().encode() + b"\n"
    if kind == "DOUBLE":
        return struct.pack("<d", value).hex().encode() + b"\n"
    if kind == "VARCHAR":
        return value.encode().hex().encode() + b"\n"
    if kind == "BLOB":
        return value.hex().encode() + b"\n"
    return str(int(value)).encode() + b"\n"


def digests(parquet):
    """A line a column: its name, and a digest of its rows as DuckDB reads them."""
    db = duckdb.connect()
    described = db.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(parquet)]).fetchall()
    lines = []
    for name, kind, *_ in described:
        quoted = name.replace('"', '""')
        rows = db.execute(f'SELECT "{quoted}" FROM read_parquet(?)', [str(parquet)])
        digest, count = 0, 0
        while batch := rows.fetchmany(100_000):
            digest = zlib.crc32(b"".join(text_of(row[0], kind) for row in batch), digest)
            count += len(batch)
        lines.append(f"{name}\t{count}\t{digest:08x}\n")
    return "".join(lines)


def runs(rng, value, longest=300):
    out = []
    while len(out) < ROWS:
        out += [value()] * rng.randrange(1, longest)
    return out[:ROWS]


def nulls(rng, values, share=0.2):
    return [None if rng.random() < share else v for v in values]


def numbers(rng):
    columns = {}

    def column(name, kind, values):
        columns[name] = pa.array(values, kind)

    for name, kind, low, high in [
        ("i8", pa.int8(), -(2**7), 2**7),
        ("i16", pa.int16(), -(2**15), 2**15),
        ("i32", pa.int32(), -(2**31), 2**31),
        ("i64", pa.int64(), -(2**63), 2**63),
        ("u8", pa.uint8(), 0, 2**8),
        ("u16", pa.uint16(), 0, 2**16),
        ("u32", pa.uint32(), 0, 2**32),
    ]:
        column(name, kind, [rng.randrange(low, high) for _ in range(ROWS)])
    bits = lambda form, size: struct.unpack(form, rng.randbytes(size))[0]
    finite = lambda form, size: next(v for v in iter(lambda: bits(form, size), None) if v == v)
    column("f32", pa.float32(), [finite("<f", 4) for _ in range(ROWS)])
    column("f64", pa.float64(), [finite("<d", 8) for _ in range(ROWS)])
    column("i32_nulls", pa.int32(), nulls(rng, [rng.randrange(-(2**31), 2**31) for _ in range(ROWS)]))
    column("constant", pa.int32(), [42] * ROWS)
    column("all_null", pa.int16(), [None] * ROWS)
    column("narrow", pa.int32(), [rng.randrange(0, 13) for _ in range(ROWS)])
    column(
        "patched",
        pa.int32(),
        [rng.randrange(2**29, 2**31) if rng.random() < 0.01 else rng.randrange(0, 100) for _ in range(ROWS)],
    )
    column("narrow_nulls", pa.int64(), nulls(rng, [rng.randrange(0, 1000) for _ in range(ROWS)]))
    column("framed", pa.int64(), [5_000_000_000 + rng.randrange(0, 5000) for _ in range(ROWS)])
    column("framed_negative", pa.int16(), [rng.randrange(-30_000, -29_000) for _ in range(ROWS)])
    column("zigzag", pa.int32(), [rng.randrange(-8, 8) for _ in range(ROWS)])
    column("runs", pa.int64(), runs(rng, lambda: rng.randrange(-(2**40), 2**40)))
    column("runs_nulls", pa.int32(), runs(rng, lambda: None if rng.random() < 0.3 else rng.randrange(1000)))
    column("sparse", pa.int32(), [rng.randrange(1, 2**30) if rng.random() < 0.02 else 7 for _ in range(ROWS)])
    column("mostly_null", pa.int64(), [rng.randrange(2**50) if rng.random() < 0.02 else None for _ in range(ROWS)])
    wide = [rng.randrange(-(2**62), 2**62) for _ in range(9)]
    column("few", pa.int64(), [rng.choice(wide) for _ in range(ROWS)])
    column("few_nulls", pa.int64(), nulls(rng, [rng.choice(wide) for _ in range(ROWS)]))
    column("few_floats", pa.float64(), [rng.choice([1.5, -2.25, 1e300, 0.0]) for _ in range(ROWS)])
    column("sequence", pa.int64(), [1000 - 3 * i for i in range(ROWS)])
    column("bools", pa.bool_(), [rng.random() < 0.5 for _ in range(ROWS)])
    column("bool_runs", pa.bool_(), runs(rng, lambda: rng.random() < 0.5))
    column("bools_nulls", pa.bool_(), nulls(rng, [rng.random() < 0.5 for _ in range(ROWS)]))
    return pa.table(columns)


def strings(rng):
    words = ["http://", "https://", "www.", "example", ".ru/", ".com/", "search?q=", "page", "&id=", "ü"]
    url = lambda: "".join(rng.choice(words) for _ in range(rng.randrange(0, 12))) + str(rng.randrange(10**6))
    few = ["", "windows-1251;charset", "UTF-8", "a value that is longer than a view holds", "ж" * 20]
    noise = lambda: "".join(chr(rng.randrange(33, 1000)) for _ in range(rng.randrange(0, 30)))
    names = [url() for _ in range(3000)]
    columns = {
        "constant": ["the same in every row"] * ROWS,
        "empty": [""] * ROWS,
        "few": [rng.choice(few) for _ in range(ROWS)],
        "few_nulls": nulls(rng, [rng.choice(few) for _ in range(ROWS)]),
        "urls": [url() for _ in range(ROWS)],
        "urls_nulls": nulls(rng, [url() for _ in range(ROWS)]),
        "names": [rng.choice(names) for _ in range(ROWS)],
        "noise": [noise() for _ in range(ROWS)],
        "mostly_empty": [url() if rng.random() < 0.02 else "" for _ in range(ROWS)],
        "mostly_null": [url() if rng.random() < 0.02 else None for _ in range(ROWS)],
        "runs": runs(rng, lambda: rng.choice(few)),
        "codes": [f"{rng.randrange(100):02}" for _ in range(ROWS)],
    }
    table = {name: pa.array(values, pa.string()) for name, values in columns.items()}
    table["binary"] = pa.array([rng.randbytes(rng.randrange(0, 20)) for _ in range(ROWS)], pa.binary())
    return pa.table(table)


def long(rng):
    """Rows enough that several scans share them, in runs, so that the file is small."""
    rows = 300_000
    words = ["", "one", "two", "three", "a value that is longer than a view holds", None]

    def spread(value):
        out = []
        while len(out) < rows:
            out += [value()] * rng.randrange(1, 2000)
        return out[:rows]

    some = lambda value: lambda: None if rng.random() < 0.2 else value()
    return pa.table(
        {
            "minute": pa.array([i // 60 for i in range(rows)], pa.int64()),
            "day": pa.array([15_000 + i // 10_000 for i in range(rows)], pa.uint16()),
            "code": pa.array(spread(some(lambda: rng.randrange(40))), pa.int16()),
            "amount": pa.array(spread(some(lambda: rng.randrange(-(2**40), 2**40))), pa.int64()),
            "price": pa.array(spread(some(rng.random)), pa.float64()),
            "paid": pa.array(spread(some(lambda: rng.random() < 0.5)), pa.bool_()),
            "word": pa.array(spread(lambda: rng.choice(words)), pa.string()),
            "page": pa.array(spread(some(lambda: f"https://example.com/{rng.randrange(10**6)}")), pa.string()),
        }
    )


def zones(rng):
    """Five zones of 8,192 rows, and 1,000 more: what each holds lies apart from the others'."""
    zone = 8192
    rows = 5 * zone + 1000
    at = [i // zone for i in range(rows)]
    long = "a text longer than the 64 bytes that a bound of it is cut to, and the same in each zone "
    return pa.table(
        {
            "number": pa.array([1000 * z + rng.randrange(8) - 2500 for z in at], pa.int32()),
            "big": pa.array([2**40 * z + rng.randrange(8) for z in at], pa.int64()),
            "unsigned": pa.array([2**31 + 1000 * z + rng.randrange(8) for z in at], pa.uint32()),
            # No value in the third zone, and in the fourth some.
            "nulls": pa.array(
                [None if z == 2 or (z == 3 and rng.random() < 0.5) else z * 10 + rng.randrange(8) for z in at], pa.int64()
            ),
            "flag": pa.array([z >= 3 for z in at], pa.bool_()),
            "float": pa.array([float("nan") if rng.random() < 0.01 else z + rng.randrange(8) / 8 for z in at], pa.float64()),
            "text": pa.array([f"{z}{rng.randrange(8)}" for z in at], pa.string()),
            "long": pa.array([None if z == 2 else f"{long}{z}{rng.randrange(8)}" for z in at], pa.string()),
            "cut": pa.array([f"{z} {long}{rng.randrange(8)}" for z in at], pa.string()),
            # No bytes of 64 are above the greatest of the second zone.
            "binary": pa.array(
                [bytes([255] * 70) if z == 1 and rng.random() < 0.1 else bytes([z, rng.randrange(9)]) for z in at],
                pa.binary(),
            ),
        }
    )


def floats(rng):
    """Numbers of few decimals and of many, of both widths, which the writer encodes in two ways."""
    rows = 3000
    bits = lambda form, *parts: struct.unpack("<d" if form == "<Q" else "<f", struct.pack(form, *parts))[0]
    # Two NaNs of other bits than the usual one's.
    nans = {"f64": bits("<Q", 0xFFF8_0000_0000_1234), "f32": bits("<I", 0xFFC0_1234)}
    columns = {}
    for name, kind in [("f64", pa.float64()), ("f32", pa.float32())]:
        special = [float("nan"), nans[name], float("inf"), float("-inf"), -0.0, 0.0, 1e-38, 3e38, rng.random()]
        price = lambda: rng.randrange(100_000) / 100
        odd = lambda value: [rng.choice(special) if rng.random() < 0.03 else value() for _ in range(rows)]
        gauss = lambda: rng.gauss(50, 10)
        for column, values in {
            "price": [price() for _ in range(rows)],
            "price_nulls": nulls(rng, [price() for _ in range(rows)]),
            "odd": odd(price),
            "odd_nulls": nulls(rng, odd(price)),
            "whole": [float(rng.randrange(-500, 500)) for _ in range(rows)],
            "quarter": odd(lambda: rng.randrange(4000) / 4),
            "quarter_nulls": nulls(rng, odd(lambda: rng.randrange(4000) / 4)),
            "large": [rng.randrange(10**6) * 1e9 for _ in range(rows)],
            "small": [rng.randrange(10**6) / 1e12 for _ in range(rows)],
            "degrees": [rng.randrange(-180_000_000, 180_000_000) / 1e6 for _ in range(rows)],
            "gauss": [gauss() for _ in range(rows)],
            "gauss_odd": nulls(rng, odd(gauss)),
            "random": [rng.random() for _ in range(rows)],
            "few": [rng.choice([1.25, 99.99, -3.5, None]) for _ in range(rows)],
            "runs": runs(rng, price, 40)[:rows],
            "mostly_null": [price() if rng.random() < 0.02 else None for _ in range(rows)],
        }.items():
            columns[f"{name}_{column}"] = pa.array(values, kind)
    return pa.table(columns)


def dates(rng):
    """Dates, times, timestamps of each unit and decimals, from before 1970 and after."""
    rows = 3000
    columns = {}

    def column(name, kind, values, some_null=True):
        columns[name] = pa.array(values, kind)
        if some_null:
            columns[f"{name}_nulls"] = pa.array(nulls(rng, values), kind)

    def each(value):
        return [value() for _ in range(rows)]

    day = lambda: rng.randrange(-9000, 20_000)
    column("date", pa.date32(), each(day))
    column("date_runs", pa.date32(), runs(rng, day, 40)[:rows], False)
    column("date_constant", pa.date32(), [-1] * rows, False)
    for unit, second in [("s", 1), ("ms", 10**3), ("us", 10**6), ("ns", 10**9)]:
        # Until 2033, and from 1938.
        seconds = lambda: rng.randrange(-(10**9), 2 * 10**9)
        kind = pa.timestamp(unit)
        column(f"at_{unit}", kind, each(lambda: seconds() * second + rng.randrange(second)))
        column(f"at_{unit}_whole", kind, each(lambda: seconds() * second))
        column(f"at_{unit}_days", kind, each(lambda: day() * 86_400 * second), False)
        if unit != "s":
            kind = pa.time32(unit) if unit == "ms" else pa.time64(unit)
            column(f"time_{unit}", kind, each(lambda: rng.randrange(86_400 * second)))
            column(f"time_{unit}_whole", kind, each(lambda: rng.randrange(86_400) * second), False)
    zoned = pa.timestamp("us", "America/New_York")
    column("zoned", zoned, each(lambda: rng.randrange(2 * 10**15)))
    column("zoned_whole", zoned, each(lambda: rng.randrange(2 * 10**9) * 10**6), False)
    micros = pa.timestamp("us")
    column("at_each_second", micros, [(1_300_000_000 + i) * 10**6 for i in range(rows)], False)
    column("at_constant", micros, [-1] * rows, False)
    column("at_null", micros, [None] * rows, False)
    column("at_few", micros, each(lambda: rng.choice([-1, 10**15, 1_234_567_890_123_456])))
    column("at_mostly_null", micros, each(lambda: day() * 10**9 if rng.random() < 0.02 else None), False)
    for precision, scale in [(4, 2), (9, 2), (12, 0), (18, 4)]:
        kind = pa.decimal128(precision, scale)
        digits = lambda value: [decimal.Decimal(v).scaleb(-scale, WIDE) for v in value]
        most = 10**precision
        name = f"decimal_{precision}_{scale}"
        column(name, kind, digits(each(lambda: rng.randrange(1 - most, most))))
        column(f"{name}_small", kind, digits(each(lambda: rng.randrange(-900, 1000))))
        column(f"{name}_constant", kind, digits([7 - most] * rows), False)
        few = [rng.randrange(most) for _ in range(4)]
        column(f"{name}_few", kind, digits(each(lambda: rng.choice(few))))
        column(f"{name}_mostly", kind, digits(each(lambda: rng.randrange(1, most) if rng.random() < 0.02 else 5)), False)
        column(f"{name}_runs", kind, digits(runs(rng, lambda: rng.randrange(most), 40)[:rows]), False)
    return pa.table(columns)


def spans(rng):
    """Three zones of 8,192 rows, and 1,000 more, of the types that are stored as numbers."""
    zone = 8192
    at = [i // zone for i in range(3 * zone + 1000)]
    second = lambda z: (z - 1) * 10**8 + rng.randrange(8)
    return pa.table(
        {
            "id": pa.array(range(len(at)), pa.int64()),
            "day": pa.array([1000 * z + rng.randrange(8) - 1500 for z in at], pa.date32()),
            "time": pa.array([z * 10**10 + rng.randrange(8) for z in at], pa.time64("us")),
            "at": pa.array([second(z) * 10**6 + rng.randrange(8) for z in at], pa.timestamp("us")),
            "whole": pa.array([None if z == 1 else second(z) * 10**9 for z in at], pa.timestamp("ns")),
            "price": pa.array([decimal.Decimal(1000 * z + rng.randrange(8) - 1500) / 100 for z in at], pa.decimal128(9, 2)),
            "amount": pa.array([decimal.Decimal((z - 1) * 10**14 + rng.randrange(8)) / 100 for z in at], pa.decimal128(18, 2)),
        }
    )


def stored(column):
    """`column` as the integers it is stored as, if it is of a type that is."""
    kind = column.type
    if pa.types.is_decimal(kind):
        digits = [None if v is None else int(v.scaleb(kind.scale, WIDE)) for v in column.to_pylist()]
        return pa.array(digits, pa.int64())
    if pa.types.is_temporal(kind):
        return column.cast(pa.int32() if kind.bit_width == 32 else pa.int64()).cast(pa.int64())
    return column


def mixed(rng):
    """Columns that are read among some of types that are not."""
    rows = 500
    at = range(rows)
    return pa.table(
        {
            "id": pa.array(at, pa.int64()),
            "tags": pa.array([[rng.randrange(9)] * (i % 3) for i in at], pa.list_(pa.int32())),
            "place": pa.array([{"x": i, "y": str(i)} for i in at]),
            "big": pa.array([rng.randrange(2**64) for _ in at], pa.uint64()),
            "half": pa.array([i % 100 / 4 for i in at], pa.float16()),
            "wide": pa.array([decimal.Decimal(rng.randrange(10**38)).scaleb(-2, WIDE) for _ in at], pa.decimal128(38, 2)),
            "word": pa.array([rng.choice(["one", "two", None]) for _ in at], pa.string()),
        }
    )


def write(here, name, table, edition=EDITION, keep=False, digest=True):
    """`keep`: the rows as Parquet too, for the queries that `wcol`'s tests ask of both."""
    import vortex.io

    with tempfile.TemporaryDirectory() as scratch:
        parquet = pathlib.Path(scratch) / "rows.parquet"
        integers = pa.table([stored(column) for column in table.columns], table.column_names)
        pq.write_table(integers, parquet)
        if digest:
            (here / f"{name}.digests").write_text(digests(parquet))
        if keep:
            pq.write_table(table, here / f"{name}.parquet", compression="zstd", store_decimal_as_integer=True)
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    options = vortex.io.VortexWriteOptions.default().with_edition(edition)
    options.write(reader, str(here / f"{name}.vortex"))


def main():
    if sys.argv[1:2] == ["digests"]:
        sys.stdout.write(digests(sys.argv[2]))
        return
    here = pathlib.Path(__file__).resolve().parent
    write(here, "numbers", numbers(random.Random(1)))
    write(here, "strings", strings(random.Random(2)))
    # Before OnPair was frozen the writer gave FSST for the same text.
    write(here, "fsst", strings(random.Random(2)), "core2026.08.0")
    # Small, of every encoding, for the tests that damage it.
    small = numbers(random.Random(5)).slice(0, 1100)
    text = strings(random.Random(6)).slice(0, 1100)
    for name in text.column_names:
        small = small.append_column(f"text_{name}", text[name])
    write(here, "small", small, keep=True)
    write(here, "long", long(random.Random(7)), keep=True)
    write(here, "zones", zones(random.Random(8)), keep=True)
    write(here, "floats", floats(random.Random(10)), keep=True)
    write(here, "dates", dates(random.Random(11)), keep=True)
    write(here, "spans", spans(random.Random(12)), keep=True)
    write(here, "mixed", mixed(random.Random(9)), keep=True, digest=False)
    write(here, "empty", numbers(random.Random(3)).slice(0, 0))
    write(here, "one_row", strings(random.Random(4)).slice(0, 1))


if __name__ == "__main__":
    main()
