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
-- Dates and times of every unit: from the first a DATE holds, the infinite, two in a year BC,
-- fractions whose last digits are zeros, and NULLs.
COPY (SELECT id::INTEGER AS id, name, d::DATE AS d, ts::TIMESTAMP AS ts, tz::TIMESTAMPTZ AS tz,
  ms::TIMESTAMP_MS AS ms, ns::TIMESTAMP_NS AS ns FROM (VALUES
  (1, 'first', '5877642-06-25 (BC)', '290309-12-22 (BC) 00:00:00', '290309-12-22 (BC) 00:00:00+00', '0044-03-15 (BC) 12:00:00.25', '1677-09-22 00:00:00'),
  (2, 'least', '-infinity', '-infinity', '-infinity', '0001-01-01 00:00:00', '1969-12-31 23:59:59.999999999'),
  (3, 'ides', '0044-03-15 (BC)', '0044-03-15 (BC) 23:59:59.5', '0044-03-15 (BC) 23:59:59.5+00', '1969-12-31 23:59:59.9', '1970-01-01 00:00:00'),
  (4, 'era', '0001-12-31 (BC)', '0001-01-01 00:00:00', '0001-01-01 00:00:00+00', '1970-01-01 00:00:00', '2026-01-02 03:04:05.12'),
  (5, NULL, NULL, NULL, NULL, NULL, NULL),
  (6, 'before', '1969-12-31', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00', '1969-12-31 23:59:59.999', '1969-12-31 23:59:59.1'),
  (7, 'day', '2026-01-02', '2026-01-02 03:04:05.12', '2026-01-02 03:04:05.12+00', '2026-01-02 03:04:05.12', '2026-01-02 03:04:05.000000001'),
  (8, 'day', '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 05:04:05+02', '2026-01-02 03:04:05', '2026-01-02 03:04:05'),
  (9, NULL, '2026-01-03', '2026-01-03 00:00:00.000001', '2026-01-03 00:00:00.000001+00', '2026-01-03 00:00:00.001', '2026-01-03 00:00:00.0001'),
  (10, 'far', '10000-01-01', '10000-01-01 00:00:00.1', '10000-01-01 00:00:00.1+00', '9999-12-31 23:59:59.999', '2262-04-11 23:47:16.854775806'),
  (11, 'last', '5881580-07-10', '294247-01-10 04:00:54.775806', '294247-01-10 04:00:54.775806+00', '294247-01-10 04:00:54.775', NULL),
  (12, 'greatest', 'infinity', 'infinity', 'infinity', NULL, NULL))
  t(id, name, d, ts, tz, ms, ns)) TO 'times.parquet' (FORMAT parquet);
-- One moment in milliseconds and in microseconds, a microsecond apart in one row, and as a day:
-- infinite and NULL ones too.
COPY (SELECT id::INTEGER AS id, ms::TIMESTAMP_MS AS ms, ts::TIMESTAMP AS ts, d::DATE AS d FROM (VALUES
  (1, 'infinity', 'infinity', 'infinity'),
  (2, '-infinity', '-infinity', '-infinity'),
  (3, NULL, NULL, NULL),
  (4, '2026-01-02 00:00:00', '2026-01-02 00:00:00', '2026-01-02'),
  (5, '2026-01-02 03:04:05.006', '2026-01-02 03:04:05.006001', '2026-01-02'),
  (6, NULL, '2026-01-02 00:00:00', NULL),
  (7, '1969-12-31 23:59:59.999', NULL, '1970-01-01'),
  (8, '294247-01-10 04:00:54.775', '294247-01-10 04:00:54.775', '294247-01-10'))
  t(id, ms, ts, d)) TO 'millis.parquet' (FORMAT parquet);
COPY (SELECT * FROM (VALUES
 (1, [1,2,3], {'a': 1, 'b': 'x'}, MAP {'k': 1}),
 (2, [], {'a': 2, 'b': NULL}, MAP {}),
 (3, NULL, NULL, NULL)
) t(id, l, st, m)) TO 'nested.parquet' (FORMAT parquet);
-- Numbers held as text, for text-against-number literals (F90-F93).
COPY (SELECT * FROM (VALUES (1, '5'), (2, '05'), (3, '7'), (4, NULL)) t(id, code)) TO 'numtext.parquet' (FORMAT parquet);
-- Texts as numbers: each spelling DuckDB reads or refuses (E609), and texts of which each but ''
-- is a number (E610-E644).
COPY (SELECT row_number() OVER ()::INTEGER AS id, t FROM (VALUES (''), (' '), (' 12 '), (chr(9)||'12'||chr(10)), (chr(160)||'12'), ('+5'), ('-5'), ('- 5'), ('--5'), ('+'), ('-'), ('-0'), ('007'), ('1.5'), ('2.5'), ('-1.5'), ('-2.5'), ('0.5'), ('1.4999999999999999999'), ('1.'), ('.5'), ('.'), ('1e3'), ('1E3'), ('1e-1'), ('1.5e1'), ('25e-1'), ('1e'), ('1e+2'), ('1e400'), ('1e-400'), ('inf'), ('-inf'), ('+inf'), ('Infinity'), ('INF'), ('nan'), ('-nan'), ('NaN'), ('1_000'), ('1__0'), ('_1'), ('1,000'), ('0x10'), ('0b11'), ('12abc'), ('true'), ('2147483647'), ('2147483648'), ('2147483647.5'), ('9223372036854775808'), ('99999999999999999999'), ('0.1'), ('1.7976931348623159e308'), ('4.9e-324'), ('3.5e38'), ('99999.99'), ('9999999.995'), ('1.005'), ('1.015'), ('１２'), ('1 2'), ('1e1000000000000'), ('-0x10'), ('+0x10'), ('0X1F'), ('0x'), ('0xg'), ('0x1_0'), ('0x7fffffffffffffff'), ('0x8000000000000000'), ('-0x8000000000000000'), ('0B11'), ('0b'), ('0b12'), ('-0b11'), ('0x1.5'), ('0x10e1'), ('0x00000000000000000001'), ('1_000.5'), ('1._5'), ('1_.5'), ('1.5_0'), ('1.5_'), ('1_'), ('1e1_0'), ('1e1.5'), ('00.5e1'), ('1e-'), ('1e+'), ('5e-1'), ('4e-1'), ('-5e-1'), ('49e-2'), ('1e18'), ('1e19'), ('9e18'), ('0e999'), ('0e99999999999'), ('0.0000000005e10'), ('922337203685477580.75e1'), ('-.5'), ('+.5'), ('-.4'), ('15e-1'), ('149e-2'), ('14999e-4'), ('1.25e1'), ('1.249e1'), ('1.49e0'), ('1.45e1'), ('1.44999999999999999999999e1'), ('12345e-10'), ('0.5e0'), ('0.49e1'), ('245e-2'), ('250e-2'), ('2.5e-1'), ('45e-2'), ('1e00000000001'), ('1e-99999999999'), ('1e2147483648'), ('2147483647.4'), ('-2147483648.4'), ('-2147483648.5'), ('9223372036854775807.5'), ('-9223372036854775808.5'), ('92233720368547758070'), ('infinityx'), ('in'), ('na'), (' inf '), ('+nan'), ('-infinity'), ('infi'), ('0x1p3'), ('1d'), ('1f'), ('1e5 x'), ('1 000'), ('1..2'), ('1.2.3'), ('..5'), ('-.'), ('e5'), ('.e5'), ('1.e2'), (chr(11)||'12'), (chr(12)||'12'), ('12'||chr(13)), (chr(31)||'12'), ('12'||chr(0)), (chr(0)), ('1'||chr(0)||'2'), ('é'), (chr(8203)||'1'), ('1%'), ('$1'), ('1,5'), ('2.4703282292062327e-324'), ('2.4703282292062328e-324'), ('1000000000000000000000000000000e-30'), ('  '), (chr(10)), ('1__0.5'), ('1_0_0'), ('_'), ('.5_5'), ('1.0e0'), ('0.'), ('0.e0'), ('0,'), ('+0'), ('-0.0'), ('-0.4'), ('tru'), ('NULL'), ('0o17'), ('1e5_0'), (NULL)) v(t)) TO 'spellings.parquet' (FORMAT parquet);
COPY (SELECT i::INTEGER AS id, CASE WHEN i % 4 = 0 THEN '' WHEN i % 7 = 0 THEN NULL ELSE (i * 37 % 100)::VARCHAR || CASE WHEN i % 3 = 0 THEN '.5' ELSE '' END END AS n,
  (i * 7919 % 1000 / 8)::VARCHAR AS x, 'k' || (i % 10) AS k FROM range(1, 41) r(i)) TO 'textnums.parquet' (FORMAT parquet);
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
-- BIGINTs about 2^53, where doubles stop holding each, and at both ends, a row group of 2048 for
-- each of the five places, so that one row group's bounds are next to another's (F471-F477).
COPY (SELECT CASE WHEN i % 5 = 4 THEN NULL ELSE (ARRAY[-9223372036854775808, -9007199254740993, 9007199254740991, 9007199254740993, 9223372036854775806])[i // 2048 + 1] + i % 2 END::BIGINT AS b
  FROM range(5 * 2048) t(i)) TO 'bigints.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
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

-- Orders as a data warehouse's models read them: times without a zone, with one, in milliseconds
-- and in nanoseconds, a BOOLEAN and a text, each some NULL; by DuckDB 2.0.1.
COPY (SELECT i::INTEGER AS id, (i * 7 % 6)::BIGINT AS customer,
             (ARRAY['paid', 'open', 'void', NULL])[i * 5 % 7 % 4 + 1] AS status,
             DATE '2026-01-01' + (i * 11 % 40)::INTEGER AS day,
             TIMESTAMP '2026-01-01 10:00:00.000001' + INTERVAL (i * 13 % 40 * 100003) SECOND AS created_at,
             CASE WHEN i % 9 <> 4 THEN TIMESTAMPTZ '2026-02-01 00:30:00.5+00' - INTERVAL (i * 17 % 40 * 1801) SECOND END AS seen_at,
             (TIMESTAMP '1969-12-31 23:59:59.75' + INTERVAL (i * 250) MILLISECOND)::TIMESTAMP_MS AS sent_ms,
             (TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (i) DAY)::TIMESTAMP_NS AS sent_ns,
             CASE WHEN i % 7 <> 3 THEN i * 5 % 3 = 0 END AS gift,
             (i * 37 % 101) / 8.0::DOUBLE AS amount
      FROM range(40) t(i)) TO 'tests/fixtures/features/orders.parquet' (FORMAT parquet);
