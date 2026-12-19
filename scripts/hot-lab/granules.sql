-- Per-granule (8192 rows) match counts of the ClickBench filters, and where each top-k's
-- answer rows lie: the ceiling of a filter-result cache (ClickHouse's query condition cache).
SET threads = 4;
CREATE VIEW h AS SELECT * FROM read_parquet('hits.parquet', file_row_number = true, binary_as_string = true);
COPY (SELECT DISTINCT row_group_id, row_group_num_rows FROM parquet_metadata('hits.parquet') ORDER BY 1)
  TO 'row-groups.csv' (HEADER);
COPY (
  SELECT file_row_number // 8192 AS g, count(*) AS n,
    count(*) FILTER (WHERE AdvEngineID <> 0) AS adv,
    count(*) FILTER (WHERE MobilePhoneModel <> '') AS mpm,
    count(*) FILTER (WHERE SearchPhrase <> '') AS sp,
    count(*) FILTER (WHERE UserID = 435090932899640449) AS q19,
    count(*) FILTER (WHERE URL LIKE '%google%') AS q20,
    count(*) FILTER (WHERE URL LIKE '%google%' AND SearchPhrase <> '') AS q21,
    count(*) FILTER (WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '') AS q22,
    count(*) FILTER (WHERE URL <> '') AS url,
    count(*) FILTER (WHERE Referer <> '') AS ref,
    count(*) FILTER (WHERE CounterID = 62) AS c62,
    count(*) FILTER (WHERE IsRefresh = 0 AND DontCountHits = 0 AND CounterID = 62) AS c62r,
    min(EventTime) AS et_min, max(EventTime) AS et_max
  FROM h GROUP BY g ORDER BY g
) TO 'granules.csv' (HEADER);
CREATE TABLE rg AS
  SELECT row_group_id AS rg, sum(row_group_num_rows) OVER (ORDER BY row_group_id) - row_group_num_rows AS start
  FROM (SELECT DISTINCT row_group_id, row_group_num_rows FROM parquet_metadata('hits.parquet'));
COPY (
  SELECT rg.rg, count(*) AS n,
    count(*) FILTER (WHERE AdvEngineID <> 0) AS adv,
    count(*) FILTER (WHERE MobilePhoneModel <> '') AS mpm,
    count(*) FILTER (WHERE SearchPhrase <> '') AS sp,
    count(*) FILTER (WHERE UserID = 435090932899640449) AS q19,
    count(*) FILTER (WHERE URL LIKE '%google%') AS q20,
    count(*) FILTER (WHERE URL LIKE '%google%' AND SearchPhrase <> '') AS q21,
    count(*) FILTER (WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '') AS q22,
    count(*) FILTER (WHERE URL <> '') AS url,
    count(*) FILTER (WHERE Referer <> '') AS ref,
    count(*) FILTER (WHERE CounterID = 62) AS c62
  FROM h ASOF JOIN rg ON h.file_row_number >= rg.start
  GROUP BY rg.rg ORDER BY rg.rg
) TO 'row-group-matches.csv' (HEADER);
COPY (
  (SELECT 'Q23' AS q, file_row_number FROM h WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10)
  UNION ALL (SELECT 'Q24', file_row_number FROM h WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10)
  UNION ALL (SELECT 'Q25', file_row_number FROM h WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10)
  UNION ALL (SELECT 'Q26', file_row_number FROM h WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10)
) TO 'topk-rows.csv' (HEADER);
