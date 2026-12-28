-- TPC-H at scale 1 and its 22 queries, one a line after an empty one so that the first is Q1, for
-- DuckDB's CLI.
INSTALL tpch;
LOAD tpch;
CALL dbgen(sf = 1);
COPY lineitem TO 'lineitem.parquet';
COPY orders TO 'orders.parquet';
COPY customer TO 'customer.parquet';
COPY part TO 'part.parquet';
COPY partsupp TO 'partsupp.parquet';
COPY supplier TO 'supplier.parquet';
COPY nation TO 'nation.parquet';
COPY region TO 'region.parquet';
.mode list
.headers off
.once tpch_queries.sql
SELECT '' UNION ALL (
  SELECT trim(regexp_replace(query, '\s+', ' ', 'g')) FROM tpch_queries() ORDER BY query_nr
);
