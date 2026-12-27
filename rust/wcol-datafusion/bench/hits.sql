-- The first 10 million rows of ClickBench's hits.parquet, its dates and times as such, for DuckDB's
-- CLI. From the URL itself it took 13.7 GiB of memory, the whole file at once.
COPY (
  SELECT * REPLACE (
    DATE '1970-01-01' + EventDate::INTEGER AS EventDate,
    epoch_ms(EventTime * 1000) AS EventTime
  )
  FROM 'hits.parquet'
  LIMIT 10000000
) TO 'hits_10m.parquet';
