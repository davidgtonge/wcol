-- The first 10 million rows of ClickBench's hits, its text, dates and times as such, for DuckDB's
-- CLI: from the files of a million rows each, as the one of them all cannot be read in part.
COPY (
  SELECT * REPLACE (
    DATE '1970-01-01' + EventDate::INTEGER AS EventDate,
    epoch_ms(EventTime * 1000) AS EventTime
  )
  FROM read_parquet(
    ['https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_' || part || '.parquet' FOR part IN range(10)],
    binary_as_string = true
  )
) TO 'hits_10m.parquet';
