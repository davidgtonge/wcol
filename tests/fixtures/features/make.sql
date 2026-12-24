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
-- Tables of their own schemas, for queries of several (the MT cases): people, and their visits in
-- two files, some of no person and one of nobody known; both have an `id` and a `day`.
COPY (SELECT i::BIGINT AS id, 'person ' || i AS name, ['Oslo', 'Rome', NULL, 'Lima'][i % 4 + 1] AS city,
             DATE '2020-01-01' + i::INTEGER AS day, i / 4.0::DOUBLE AS score
      FROM range(40) t(i)) TO 'people.parquet' (FORMAT parquet);
CREATE TABLE visits AS SELECT i::INTEGER AS id, CASE WHEN i % 11 = 0 THEN NULL ELSE (i * 7) % 45 END::BIGINT AS person,
             DATE '2020-01-01' + (i % 60)::INTEGER AS day, (i % 9)::INTEGER AS pages, (i * 1.25)::DECIMAL(10,2) AS price
      FROM range(300) t(i);
COPY (FROM visits WHERE id < 170 ORDER BY id) TO 'visits_1.parquet' (FORMAT parquet);
COPY (FROM visits WHERE id >= 170 ORDER BY id) TO 'visits_2.parquet' (FORMAT parquet);
COPY (SELECT * FROM (VALUES ('Oslo', 'Norway'), ('Rome', 'Italy'), ('Paris', 'France')) t(city, country))
  TO 'cities.parquet' (FORMAT parquet);

-- DECIMALs of 32 and 64 bits and of four scales, some NULL, beside a DOUBLE and an INTEGER.
COPY (
  SELECT i AS id, i % 5 AS g,
    CASE WHEN i % 11 = 0 THEN NULL ELSE ((i * 7919 % 20011 - 10005) / 100)::DECIMAL(9, 2) END AS s,
    CASE WHEN i % 13 = 0 THEN NULL ELSE ((i * 104729 % 2000003 - 1000001) / 100)::DECIMAL(15, 2) END AS m,
    ((i * 31 % 1000) / 10000)::DECIMAL(15, 4) AS r,
    (i * 65537 % 2000003 - 1000001)::DECIMAL(9, 0) AS w,
    ((i * 15485863 % 32452843 - 16226421) * 250000000)::DECIMAL(18, 2) AS big,
    (i * 37 % 101) / 8 AS x, (i * 53 % 211)::INTEGER AS n
  FROM range(150) t(i)
) TO 'tests/fixtures/features/decimals.parquet' (FORMAT parquet, COMPRESSION snappy);

-- FLOATs of 32 bits and the DOUBLEs of the same values, for quantiles of each: of groups 0 to 6,
-- plain values of an even and an odd count, a NaN, two infinities, one of each sign, only NaNs,
-- and only NULLs; by DuckDB 2.0.1.
COPY (
  SELECT g::INTEGER AS g, v::FLOAT AS f, v::FLOAT::DOUBLE AS d FROM (
    SELECT i % 2 AS g, (i * 37 % 101 - 50) / 7 AS v FROM range(41) t(i)
    UNION ALL SELECT * FROM (VALUES
      (2, 0.1), (2, 'nan'), (2, 1e10), (2, NULL), (3, 1.5), (3, 'inf'), (3, 'inf'), (3, -2.25),
      (4, '-inf'), (4, 'inf'), (4, NULL), (5, 'nan'), (5, 'nan'), (6, NULL)) u(g, v))
) TO 'tests/fixtures/features/floats.parquet' (FORMAT parquet);
