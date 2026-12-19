-- The files DuckDB's Parquet tests (test/sql/copy/parquet) write with COPY, written the same way
-- for the tests ported from them (rust/wcol/tests/runtime/duckdb_parquet.rs). duckdb_answers.py
-- runs this from tests/fixtures/duckdb.

-- parquet_dictionary_partial_batches.test
CREATE TABLE expected AS
SELECT i AS id,
       ((i // 2048) % 3)::INTEGER AS filter_col,
       CASE WHEN i % 19 = 0 THEN NULL
            WHEN i % 257 < 32 THEN 'repeated'
            ELSE lpad((i % 200)::VARCHAR, 3, '0') END AS s,
       CASE WHEN i % 31 = 0 THEN NULL ELSE (hash(i) % 2047)::INTEGER END AS n,
       CASE WHEN i % 23 = 0 THEN NULL ELSE i % 7 < 3 END AS b,
       CASE WHEN i % 29 = 0 THEN NULL ELSE [i % 17, NULL, i % 11] END AS l
FROM range(65017) t(i);
COPY expected TO 'written/partial_v1.parquet' (PARQUET_VERSION 'v1', ROW_GROUP_SIZE 20480);
COPY expected TO 'written/partial_v2.parquet' (PARQUET_VERSION 'v2', ROW_GROUP_SIZE 20480);

-- parquet_single_dictionary_match.test
COPY (
    SELECT i AS id, CASE WHEN i % 11 = 0 THEN NULL WHEN i % 3 = 0 THEN 'reject'
           WHEN i = 7000 THEN 'one-off-long-string'
           WHEN i < 4096 THEN 'accepted-long-string-a' WHEN i < 8192 THEN 'accepted-long-string-b'
           WHEN i % 2 = 0 THEN 'accepted-long-string-c' ELSE 'accepted-long-string-d' END AS k
    FROM range(14341) t(i)
) TO 'written/dict_single_match.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 4096);

-- parquet_all_null_column.test: its flat files (WCOL reads no nested column).
COPY (SELECT range AS i, NULL::BIGINT AS n FROM range(10000))
TO 'written/all_null.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 2048);
COPY (SELECT range AS i, NULL::VARCHAR AS s, NULL::DOUBLE AS d, NULL::DATE AS dt FROM range(5000))
TO 'written/all_null_types.parquet' (FORMAT PARQUET);

-- parquet_all_nan_row_group.test
COPY (
    SELECT CASE WHEN i < 4096 THEN i::DOUBLE WHEN i % 10 = 0 THEN NULL ELSE 'nan'::DOUBLE END AS d
    FROM range(6144) t(i)
) TO 'written/all_nan_row_group.parquet' (ROW_GROUP_SIZE 2048);

-- parquet_signed_nan.test: for each type, RLE_DICTIONARY (V2) and PLAIN. Its PLAIN_DICTIONARY (V1)
-- files are left out: DuckDB 1.3.2 writes them as RLE_DICTIONARY too, with one NaN entry.
CREATE VIEW signed_nan_float AS
SELECT i, (CASE WHEN i % 2 = 0 THEN 'NaN' ELSE '-NaN' END)::FLOAT AS x,
          (CASE WHEN i % 2 = 0 THEN '-NaN' ELSE 'NaN' END)::FLOAT AS y
FROM range(4096) t(i);
CREATE VIEW signed_nan_double AS
SELECT i, (CASE WHEN i % 2 = 0 THEN 'NaN' ELSE '-NaN' END)::DOUBLE AS x,
          (CASE WHEN i % 2 = 0 THEN '-NaN' ELSE 'NaN' END)::DOUBLE AS y
FROM range(4096) t(i);
COPY (FROM signed_nan_float ORDER BY i) TO 'written/signed_nan_FLOAT_RLE_DICTIONARY.parquet'
(FORMAT PARQUET, PARQUET_VERSION V2, DICTIONARY_SIZE_LIMIT 16);
COPY (FROM signed_nan_float ORDER BY i) TO 'written/signed_nan_FLOAT_PLAIN.parquet'
(FORMAT PARQUET, PARQUET_VERSION V1, DICTIONARY_SIZE_LIMIT 0);
COPY (FROM signed_nan_double ORDER BY i) TO 'written/signed_nan_DOUBLE_RLE_DICTIONARY.parquet'
(FORMAT PARQUET, PARQUET_VERSION V2, DICTIONARY_SIZE_LIMIT 16);
COPY (FROM signed_nan_double ORDER BY i) TO 'written/signed_nan_DOUBLE_PLAIN.parquet'
(FORMAT PARQUET, PARQUET_VERSION V1, DICTIONARY_SIZE_LIMIT 0);
