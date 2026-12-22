-- The feature matrix's small fixtures (tests/fixtures/features/cases.jsonl), written by the
-- DuckDB 1.3.2 CLI from this directory:  duckdb < make.sql
-- The codec_* files are 200 rows of the 500k ClickBench sample, one per codec, and one written
-- as Parquet V2.
SET memory_limit='1GB'; SET threads=1;
CREATE TABLE tiny AS SELECT * FROM (VALUES
 (1, 10::BIGINT, 0.1::DOUBLE, 1.5::DOUBLE, 'apple', 'a', true),
 (2, NULL, 0.2, 2.5, 'Banana', 'b', false),
 (3, 30, NULL, NULL, NULL, 'a', NULL),
 (4, 40, -0.0, -0.0, 'cherry pie', NULL, true),
 (5, NULL, 0.0, 'NaN'::DOUBLE, '', 'b', false),
 (6, 60, 7.25, 1e300, 'apple', 'c', true),
 (7, 70, -3.5, -1.0, 'Äpfel', NULL, false),
 (8, 10, 1e-3, 2.5, 'naïve café', 'a', true)
) t(id, n, f, d, s, g, b);
COPY tiny TO 'tiny.parquet' (FORMAT parquet);
COPY (SELECT range::INTEGER AS id, NULL::VARCHAR AS t, NULL::BIGINT AS z FROM range(10)) TO 'allnull.parquet' (FORMAT parquet);
COPY (SELECT * FROM (VALUES
 (1, DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05.123456', 12.34::DECIMAL(10,2), 18446744073709551615::UBIGINT, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID, TIME '01:02:03', 4000000000::UINTEGER),
 (2, DATE '1969-12-31', TIMESTAMP '1999-12-31 23:59:59', -0.5::DECIMAL(10,2), 1::UBIGINT, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID, TIME '23:00:00', 1::UINTEGER)
) t(id, dt, ts, dec, ub, uu, tm, ui)) TO 'types.parquet' (FORMAT parquet);
COPY (SELECT * FROM (VALUES
 (1, [1,2,3], {'a': 1, 'b': 'x'}, MAP {'k': 1}),
 (2, [], {'a': 2, 'b': NULL}, MAP {}),
 (3, NULL, NULL, NULL)
) t(id, l, st, m)) TO 'nested.parquet' (FORMAT parquet);
-- Numbers held as text, for text-against-number literals (F90-F93).
COPY (SELECT * FROM (VALUES (1, '5'), (2, '05'), (3, '7'), (4, NULL)) t(id, code)) TO 'numtext.parquet' (FORMAT parquet);
CREATE TABLE slice AS SELECT CounterID, URL, UserID, ResolutionWidth, Title, EventTime
  FROM read_parquet('../../../data/hits_subset_500k.parquet') LIMIT 200;
COPY slice TO 'codec_uncompressed.parquet' (FORMAT parquet, COMPRESSION uncompressed);
COPY slice TO 'codec_snappy.parquet' (FORMAT parquet, COMPRESSION snappy);
COPY slice TO 'codec_gzip.parquet' (FORMAT parquet, COMPRESSION gzip);
COPY slice TO 'codec_zstd.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY slice TO 'codec_lz4.parquet' (FORMAT parquet, COMPRESSION lz4);
COPY slice TO 'codec_brotli.parquet' (FORMAT parquet, COMPRESSION brotli);
COPY (SELECT *, ResolutionWidth / 7.0 AS ratio FROM slice) TO 'codec_v2.parquet' (FORMAT parquet, PARQUET_VERSION V2);
-- Days: a twentieth of the 500k sample, which holds one day, its rows spread over 45 days from
-- 2013-06-20 by WatchID, for windows over more than one day (S94-S96); by DuckDB 1.5.3.
COPY (SELECT UserID, DATE '2013-06-20' + CAST((WatchID // 7) % 45 AS INTEGER) AS EventDate, IsMobile
  FROM read_parquet('../../../data/hits_subset_500k.parquet') WHERE WatchID % 20 = 0
  ORDER BY EventDate, UserID) TO 'days.parquet' (FORMAT parquet);
