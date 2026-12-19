#!/usr/bin/env python3
"""Write scanner v2's own Parquet fixtures with DuckDB, deterministically.

    python3 tests/fixtures/make_fixtures.py

Every physical type the scanner supports, with NULLs in each, over several row groups. The UUID
columns are FIXED_LEN_BYTE_ARRAY(16): u_low dictionary-encoded, u_high PLAIN.
    nulls_v1.parquet   data pages V1, Snappy: PLAIN and dictionary encodings
    nulls_v2.parquet   Parquet 2 encodings, uncompressed: DELTA_BINARY_PACKED,
                       DELTA_LENGTH_BYTE_ARRAY and dictionary. DuckDB still writes V1 page
                       headers; the only V2 pages are in the repository's shared fixtures. No
                       DOUBLE: DuckDB writes it as BYTE_STREAM_SPLIT, which the scanner
                       does not decode.
    nulls_gzip.parquet data pages V1, gzip.
    nulls_zstd.parquet data pages V1, ZSTD.
Then refresh the oracle's answers with tests/oracle/duckdb_answers.py.
"""
import pathlib
import subprocess
import sys

HERE = pathlib.Path(__file__).parent

TABLE = """
CREATE TABLE t AS SELECT
  CASE WHEN i % 7 = 0 THEN NULL ELSE (i * 37 % 1000)::INTEGER END AS i32,
  CASE WHEN i % 11 = 0 THEN NULL ELSE i::BIGINT * 1000003 - 5000000 END AS i64,
  CASE WHEN i % 5 = 0 THEN NULL ELSE (i % 100)::FLOAT / 4 END AS f32,
  CASE WHEN i % 13 = 0 THEN NULL ELSE i::DOUBLE / 8 - 100 END AS f64,
  CASE WHEN i % 3 = 0 THEN NULL ELSE i % 2 = 0 END AS b,
  CASE WHEN i % 9 = 0 THEN NULL WHEN i % 10 = 1 THEN '' ELSE 'k' || (i % 50) END AS low,
  CASE WHEN i % 17 = 0 THEN NULL ELSE 'v' || i END AS high,
  CASE WHEN i % 19 = 0 THEN NULL
       ELSE ('00000000-0000-4000-8000-' || lpad((i % 40)::VARCHAR, 12, '0'))::UUID END AS u_low,
  CASE WHEN i % 23 = 0 THEN NULL ELSE md5(i::VARCHAR)::UUID END AS u_high
FROM range(30000) r(i);
"""

COPIES = f"""
COPY t TO '{HERE / "nulls_v1.parquet"}'
  (FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE 4000);
COPY (SELECT * EXCLUDE (f64) FROM t) TO '{HERE / "nulls_v2.parquet"}'
  (FORMAT parquet, COMPRESSION uncompressed, ROW_GROUP_SIZE 4000, PARQUET_VERSION V2);
COPY t TO '{HERE / "nulls_gzip.parquet"}'
  (FORMAT parquet, COMPRESSION gzip, ROW_GROUP_SIZE 4000);
COPY t TO '{HERE / "nulls_zstd.parquet"}'
  (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 4000);
"""

run = subprocess.run(["duckdb", "-c", "SET memory_limit='512MB'; SET threads=1;" + TABLE + COPIES],
                     capture_output=True, text=True)
if run.returncode:
    sys.exit(run.stderr)
for path in sorted(HERE.glob("*.parquet")):
    print(path.name, path.stat().st_size)
