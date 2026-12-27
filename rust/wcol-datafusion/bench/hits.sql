-- The first 10 million rows of ClickBench's hits, its dates and times as such, for DuckDB's CLI.
COPY (
  SELECT * REPLACE (
    DATE '1970-01-01' + EventDate::INTEGER AS EventDate,
    epoch_ms(EventTime * 1000) AS EventTime
  )
  FROM 'https://datasets.clickhouse.com/hits_compatible/hits.parquet'
  LIMIT 10000000
) TO 'hits_10m.parquet';
