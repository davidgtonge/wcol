-- The first 30 million rows of ClickBench's hits, for DuckDB's CLI: those of `hits.sql`'s file, which
-- has to be there, and 20 million more made as it makes them.
COPY (
  FROM 'hits_10m.parquet'
  UNION ALL
  SELECT * REPLACE (
    DATE '1970-01-01' + EventDate::INTEGER AS EventDate,
    epoch_ms(EventTime * 1000) AS EventTime
  )
  FROM read_parquet(
    ['https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_' || part || '.parquet' FOR part IN range(10, 30)],
    binary_as_string = true
  )
) TO 'hits_30m.parquet';
