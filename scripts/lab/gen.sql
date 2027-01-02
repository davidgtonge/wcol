SET memory_limit='2GB'; SET max_temp_directory_size='300MB';
-- customers: an id each (c), some ids twice (r), one id twice and two with no id (s); texts that are alike, empty or NULL
CREATE TEMP TABLE base AS SELECT i, (i*7919)%210000 AS h FROM range(210000) t(i);
COPY (SELECT h+5 AS id, 'name '||(h%1000) AS name, CASE WHEN h%7<>0 THEN 'addr '||(h%50021) END AS addr, (h%25)::INT AS nat, (h%13)-6 AS bal, CASE WHEN h%5=0 THEN '' ELSE 'seg'||(h%4) END AS seg, (h%100)/4.0 AS f FROM base) TO 't/c.parquet';
COPY (SELECT CASE WHEN h%50=3 THEN (h+1)*2 ELSE h*2 END AS id, 'name '||(h%1000) AS name, CASE WHEN h%7<>0 THEN 'addr '||(h%50021) END AS addr, (h%25)::INT AS nat, (h%13)-6 AS bal, CASE WHEN h%5=0 THEN '' ELSE 'seg'||(h%4) END AS seg, (h%100)/4.0 AS f FROM base) TO 't/r.parquet';
COPY (SELECT CASE WHEN h=900 THEN 901 WHEN h IN (7,8) THEN NULL ELSE h END AS id, 'name '||(h%1000) AS name, CASE WHEN h%7<>0 THEN 'addr '||(h%50021) END AS addr, (h%25)::INT AS nat, (h%13)-6 AS bal, CASE WHEN h%5=0 THEN '' ELSE 'seg'||(h%4) END AS seg, (h%100)/4.0 AS f FROM base UNION ALL SELECT 300000,'far',NULL,1,0,'x',0) TO 't/s.parquet';
COPY (SELECT n::INT AS nid, CASE WHEN n<>3 THEN 'nation '||(n%20) END AS nname, n%5 AS reg FROM range(24) t(n)) TO 't/n.parquet';
-- their orders: few values, so that sums tie; some of no customer, and some of none at all
CREATE TEMP TABLE o AS SELECT CASE WHEN i%97=0 THEN NULL ELSE (i*31)%213000 END AS oid, i%5 AS v, CASE WHEN i%11<>0 THEN i%7-3 END AS w, ((i*37)%1000)/8.0 AS x, (0.25*((i*13)%100))::DOUBLE AS y, (((i*17)%10000)/100.0)::DECIMAL(9,2) AS d, DATE '2020-01-01'+((i*53)%700)::INT AS day, 'k'||(i%3) AS t FROM range(1300000) t(i);
COPY o TO 't/o.parquet';
COPY (SELECT * FROM o WHERE day < DATE '2021-01-01') TO 't/o_0.parquet'; COPY (SELECT * FROM o WHERE day >= DATE '2021-01-01') TO 't/o_1.parquet';
COPY (SELECT * FROM 't/c.parquet' WHERE nat<9) TO 't/c_0.parquet'; COPY (SELECT * FROM 't/c.parquet' WHERE nat>=9) TO 't/c_1.parquet';
COPY (SELECT * FROM 't/r.parquet' WHERE nat<9) TO 't/r_0.parquet'; COPY (SELECT * FROM 't/r.parquet' WHERE nat>=9) TO 't/r_1.parquet';
COPY (SELECT * FROM 't/s.parquet' WHERE nat<9) TO 't/s_0.parquet'; COPY (SELECT * FROM 't/s.parquet' WHERE nat>=9) TO 't/s_1.parquet';
-- customers of whom some have two or three rows that are equal in every column, and some two that differ in one
COPY (SELECT h*2 AS id, 'name '||(h%1000) AS name, CASE WHEN h%7<>0 THEN 'addr '||(h%50021) END AS addr, (h%25)::INT AS nat, (h%13)-6 AS bal, CASE WHEN h%5=0 THEN '' ELSE 'seg'||(h%4) END AS seg, (h%100)/4.0 AS f FROM base
  UNION ALL SELECT h*2, 'name '||(h%1000), CASE WHEN h%7<>0 THEN 'addr '||(h%50021) END, (h%25)::INT, (h%13)-6, CASE WHEN h%5=0 THEN '' ELSE 'seg'||(h%4) END, (h%100)/4.0 FROM base, range(2) WHERE h%997=5
  UNION ALL SELECT h*2, 'name '||(h%1000), NULL, (h%25)::INT, (h%13)-6, 'other', (h%100)/4.0 FROM base WHERE h%991=7) TO 't/d.parquet';
COPY (SELECT * FROM 't/d.parquet' WHERE nat<9) TO 't/d_0.parquet'; COPY (SELECT * FROM 't/d.parquet' WHERE nat>=9) TO 't/d_1.parquet';
