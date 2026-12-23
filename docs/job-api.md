# Job API

`POST /jobs` takes a job, and `GET /jobs/{jobId}` reports on it. Every `/jobs` route needs `Authorization: Bearer <token>` matching the Worker's `WCOL_API_TOKEN` secret; a Worker without the secret answers 401 to every job (unless `WCOL_ALLOW_ANONYMOUS` is `"1"`, for local Miniflare runs only).

## Routes

| Route | Answer |
|---|---|
| `POST /jobs` | A `json` job that finishes within the sync budget returns its result. Any other job returns `202` with `{ "jobId": ... }` |
| `GET /jobs/{jobId}` | State (`accepted`, `running`, `completed`, `failed`), attempts, node count, timings and bytes read; plus the result, manifest key or output key once complete |
| `GET /jobs/{jobId}/live` | A snapshot of the running graph: tasks, edges, bytes and data centres. The console polls this |
| `GET /version` | The deploy id. The deploy script waits for it to change |
| `GET /recordings/{name}.json` | A recorded console run, bundled at build time, or `404`. Public: visitors without a token replay these |
| `POST /admin/shutdown` | Ops only. Needs header `x-wcol-shutdown` matching `WCOL_SHUTDOWN_SECRET` (`403` otherwise, and always when the secret is unset). Aborts and purges a job's node objects, aborts its container reducers and purges its coordinator. Body: optional `jobIds` (default: every job under `_jobs/`), `attempts` (default `[1, 2, 3]`), `slots` (default: found from the job's records in R2) and `timeoutMs` per call (default 5000) |
| `GET /` | The console |

The sync budget is `WCOL_JOB_SYNC_MS` (10 s by default). With `0`, every job is asynchronous.

## Request

```json
{
  "idempotencyKey": "client-token",
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT CounterID, COUNT(*) AS c FROM hits GROUP BY CounterID ORDER BY c DESC LIMIT 20",
  "output": { "format": "json", "rowCap": 1000 }
}
```

- `sources` maps each table name to one object. It can be `{ "bucket", "key" }`, `{ "bucket", "keys": [...] }` (several objects with one schema, read as one table), one URL `{ "key": "https://..." }`, or several URLs `{ "keys": ["https://...", ...] }`. A prefix or a glob is not a source. `bucket` names an R2 binding: Workers have one, `output`. A source may also declare `"types": { "EventDate": "DATE", "EventTime": "TIMESTAMP_S" }`: a plain INT32 of days read as a DATE, a plain INT64 of seconds as a TIMESTAMP, as a view's casts would ([Column types](#column-types)).
- `sql` is optional for a Parquet export. Without it, the export copies every row and column. `FROM` must name a table in `sources`. A job reads one table. Queries that group it by the keys they are combined on are fused into one grouped query that reads it once: an `INNER` or `LEFT JOIN` on those keys (a NULL key matches nothing), `INTERSECT` and `EXCEPT` (a NULL key matches a NULL key; a query of plain rows counts as grouped by what it selects), and in `WHERE` an `[NOT] EXISTS` correlated on them by equalities or an `IN (SELECT key ...)` of the reader's key. Otherwise a `[NOT] EXISTS` correlated on one equality runs as `[NOT] IN` of the keys its rows have (only those the reader's rows have too, where both read the table; a NULL key kept by `NOT EXISTS`), and an `INNER JOIN` of rows to a query that selects only its one group key runs as `IN` of that query. Of a `LEFT JOIN`'s right side a query may read `COUNT(*)`, `SUM`, `AVG`, `MIN` and `MAX`, and arithmetic, casts, `ROUND` and `NULLIF` of them, which are NULL where that side has no row; its key, a `COALESCE`, a `CASE` or any other count is refused, so ask for the rows without a match by `NOT EXISTS`, not by `r.key IS NULL`. (The key may be read where the right side's filters are all the left's too.) `SELECT *` of a join is refused, and so is a join of two grouped queries of which one is a `WITH` query that reads a table by a name another `WITH` query takes. An `EXISTS` of a query that groups or aggregates, or has an `OFFSET` or `LIMIT 0`, is refused. Any other `INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI` or `ANTI JOIN` of two tables or queries on an equality is a hash join, on the native host only. A `CROSS JOIN` takes a side of one row, such as a query of totals, or an equality of the two sides in `WHERE`. A `NATURAL`, `ASOF`, `POSITIONAL` or comma join, `INTERSECT ALL` and `EXCEPT ALL` are refused by name. The queries of a `UNION` or `UNION ALL`, at most 32 in all, run one after another, each as such a graph, and write one table, whose columns the first query names: an integer beside a float is a float, and any other two types in one column are refused. So do the queries of an `INTERSECT` or `EXCEPT` that are not fused, each row beside the side it is of, and the rows on both sides, or on the left alone, are kept, each once. A constant, or a value subquery, beside aggregates is one more key of a query that groups; of one that does not, as `SELECT 'mobile' AS segment, COUNT(*)`, it is selected from the one group, which runs first as a step. A `SELECT` without `FROM` is answered as one row when each of its items is a value subquery, `SELECT (SELECT COUNT(*) FROM (... INTERSECT ...))`, and refused otherwise. A `WITH` query or a query in `FROM` (with an alias, `AS t (a, b)` naming its columns) is read when it only filters, projects or computes columns, which is the same as asking its reader for them. One that groups its rows, or keeps some of them by `LIMIT` or `OFFSET`, runs first as a graph of its own that writes its rows as Parquet, a table its readers then read as they read a source: on Workers in R2 under `_jobs/{jobId}/s{step}/`, which expires with the job's other objects; natively in a temporary directory removed when the job ends; in a browser in memory, counted against the query's budget. `WITH RECURSIVE` is refused. A CTE runs once however often it is read, and once if it is not read at all. A window function in a grouped query reads the groups as if they were a query in its `FROM`, which runs as a step of its own; each item of such a query needs a name, a column's or an alias. An expression over keys and aggregates other than arithmetic, comparisons, `ROUND`, `NULLIF`, `COALESCE` and casts to DOUBLE of numbers runs as such a step too, and its items need no names. Where an alias and a column share a name, an `ORDER BY` item that is only that name, and `HAVING` outside its aggregates, read the alias, unless the query groups by that column, which `HAVING` then reads; `WHERE`, `GROUP BY`, an aggregate and an expression in `ORDER BY` read the column. A number in `GROUP BY` or `ORDER BY` is an item's position only where the query writes it, not where a nested query's column or a subquery's answer is one, and is refused from a table's `*` on.
- A subquery in an expression, `x [NOT] IN (SELECT one column ...)` or a value `(SELECT ...)` in `WHERE`, `SELECT` or `HAVING`, runs before the query, as a graph of its own; its rows stand in its place as literals, with SQL's NULL rules. It reads the job's table, or a CTE's, and nothing of its reader's rows; a subquery of a `TIME`, `TIMESTAMP`, `DECIMAL` or `UUID` column is refused; a `DATE`'s values stand in as DATE literals. A value subquery of more than one row is an error, and one of none is NULL. A correlated value subquery is one of aggregates, on equalities of its reader's columns with its own: its `COUNT` is 0 and any other aggregate NULL where it has no row. Of the table whose groups its reader reads, on all of their keys, it is computed with those groups, `SELECT o.k, (SELECT COUNT(DISTINCT u) FROM t WHERE t.k = o.k AND a = 1) FROM (SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY n DESC LIMIT 10) o`, or the same in a grouped query's own `SELECT`, `HAVING` or `ORDER BY`; any other is grouped by those columns and joined to what its reader reads, by a `LEFT JOIN`, those of one table on the same columns by one. Where a `LIMIT` keeps at most 4,096 of its reader's rows, it groups only theirs, by a step that lists their first key. It may also select a column of a grouped query it finds one group of, all of whose keys it equates, or count the rows of a `WITH` query before its reader's, `(SELECT COUNT(*) FROM c i WHERE i.k = o.k AND i.x > o.x)`, which is a rank. An `EXISTS` with one inequality besides (`AND t.x > o.y`) compares the `MAX` or `MIN` of its rows. One on several columns, or on more than an equality, is a `SEMI JOIN`, and `NOT EXISTS` an `ANTI JOIN`, with the distinct values it compares; a correlated `[NOT] IN` in `WHERE` is the `EXISTS` it means. A query with several of these joins runs each but the last as a step before it, and is refused where its `GROUP BY` or `HAVING` names an alias, which may be a column. A subquery that may give a row more than one value is refused. A query holds at most 16 subqueries, CTEs and queries in `FROM` together, and an `IN` subquery's values take at most 4 MiB as the list each scan compiles, 64 bytes a number and 112 a text besides its bytes (65,536 numbers). Past the first it is refused; past the second the subquery runs again as a table, by a step more, which its reader is joined to: by a `SEMI JOIN` where the `IN` is a conjunct of `WHERE`, by an `ANTI JOIN` where a `NOT IN` is, and by a `LEFT JOIN` where either is within a condition, `a = 1 OR x IN (...)` or `CASE WHEN x IN (...) THEN`. Such a `NOT IN` is refused if a value is NULL, and so are such a set under a `NOT` or outside a condition, a second one in one query, and one in a query that reads a `JOIN`. A join runs on the native host only.
- `idempotencyKey` is optional. A repeated key with the same body returns the first job as `GET /jobs/{jobId}` does, with `"idempotent": true` (and a finished `json` job's rows under `result`), instead of starting another; with a different body it answers `409`.
- `jobId` is optional and names the job (it must match `[A-Za-z0-9_-]{1,64}`, or the request gets `400`). Without it, the job id comes from `idempotencyKey`, or is random. Reusing a `jobId` with a different body answers `409`.

### Tuning

These are optional. Without them, or with `null` or a count of `0`, the planner and the coordinator decide. A value of the wrong type, or one the field does not take, gets `400` naming the field.

| Field | Meaning |
|---|---|
| `maxNodes` | The most scan tasks (default `WCOL_MAX_NODES`, 32) |
| `hashReducers` | A fixed reducer count, instead of the planner's estimate |
| `reducers` | `"auto"` (default), `"node"` or `"container"`: where hash reducers run |
| `reducerInstance` | The container instance type: `lite`, `basic` (default), `standard-1` to `standard-4` |
| `targetGroupBytes` | A reducer's group table size before it spills (16 MiB on nodes; on containers, the instance's memory less 128 MiB) |
| `groupSpill` | `false` makes a reducer fail at its hard limit instead of spilling |
| `minBytesPerNode` | The fewest planned scan bytes per scan task (64 KiB by default), so a small scan stays on few nodes |
| `maxActiveIngress` | Scan streams a reducer reads at once, 1 to 64 (default `WCOL_MAX_ACTIVE_INGRESS`, 8) |
| `failFirstAttemptTaskId` | Fault injection for retry tests: `"n<taskId>"` makes that task fail mid-stream on the first attempt only |

With `"reducers": "auto"`, the coordinator compares the planner's estimate of group state with what node reducers can hold in memory (128 of them × 16 MiB). It sends larger aggregates to 64 `basic` containers.

## Column types

A query reads each column as its Parquet file declares it. WCOL reads flat columns of these types, and a `json` answer prints them so:

| Logical type | Physical types | Printed |
|---|---|---|
| none; a signed INT of any width; an unsigned INT(8) or INT(16) | BOOLEAN, INT32, INT64, FLOAT, DOUBLE | a number, an integer past ±(2^53 − 1) as a string |
| an unsigned INT(32) or INT(64) whose row groups' statistics show every value below 2^31 or 2^63 | INT32, INT64 | a number, as above |
| none, STRING, ENUM, JSON | BYTE_ARRAY | text |
| DATE | INT32 | `"2020-01-02"` |
| TIME (MILLIS in INT32; MICROS or NANOS in INT64) | INT32, INT64 | `"12:30:00.5"`, trailing zeros dropped; isAdjustedToUTC, `"12:30:00.5+00"` |
| TIMESTAMP (MILLIS, MICROS or NANOS); a source's declared `TIMESTAMP_S` | INT64 | `"2020-01-02 12:30:00.5"`; isAdjustedToUTC in UTC, `"2020-01-02 12:30:00.5+00"` |
| DECIMAL of up to 18 digits | INT32, INT64 | a number, `1.15`; a string past ±(2^53 − 1) unscaled |
| UUID | FIXED_LEN_BYTE_ARRAY(16) | `"cfcd2084-95d5-65ef-66e7-dff9f98764da"` |

These print as DuckDB casts them to text, and a DECIMAL as DuckDB's JSON prints it: a year before 1 as `"0001-12-31 (BC)"`. A TIME or TIMESTAMP that only a legacy converted type annotates prints without `+00`, as DuckDB reads it. A TIME outside a day fails the query as bad input.

- A literal compared with a typed column is read as its type: `'2020-01-02'` for a DATE; `'12:30:00.5'` for a TIME; `'2020-01-02 12:30:00.5'` or `'2020-01-02T12:30:00.5'` for a TIMESTAMP, with an offset (`Z`, `+01`, `-05:30`) only for one adjusted to UTC, in which no offset means UTC; a number for a DECIMAL. One between two stored values compares exactly: `dec = 1.155` on a DECIMAL(4, 2) matches no row, `dec > 1.155` the rows above 1.15. A literal of another type is a planning error.
- `TRUE` and `FALSE` are the 1 and 0 a BOOLEAN column holds, in a condition or a comparison. A number is a condition, true where it is not 0, so `WHERE b`, `NOT b` and `CASE WHEN b` read a BOOLEAN; a text is not.
- `TIMESTAMP '2020-01-02 03:04:05'` and `CAST('…' AS TIMESTAMP)` compare with a local TIMESTAMP or a DATE, and `TIMESTAMPTZ '…'` with an instant; none is a value to select. Of a time in text, digits past a microsecond are dropped, as DuckDB drops them, but beside a column of nanoseconds.
- `DATE '2020-01-02'` and `CAST('2020-01-02' AS DATE)` are a DATE, any time in the text left off; another form of a date in text is a planning error, and so is a cast of a text column to a DATE.
- MIN, MAX, COUNT, COUNT(DISTINCT), GROUP BY and ORDER BY take any of them; SUM and AVG a DECIMAL, its AVG computed in a double. Arithmetic, other functions, `LIKE`, SUM or AVG of another typed column, and comparing a UUID with a literal are planning errors.
- `EXTRACT(YEAR|QUARTER|MONTH|WEEK|DAY|DOW|ISODOW|DOY|HOUR|MINUTE|SECOND FROM x)` of a DATE or TIMESTAMP is an integer (a DATE's time 0, a second whole, a week ISO 8601's), its `EPOCH` a DOUBLE of seconds, and `DATE_TRUNC('year'|...|'second', x)` a TIMESTAMP in the same unit, or in seconds of a DATE, as DuckDB's are. `CAST(x AS DATE)` of a TIMESTAMP without a time zone is its day. Other fields, and either of a TIME, are planning errors.
- A number written with a point is a DOUBLE, where DuckDB makes it a DECIMAL: beside one, as in `UserID + 0.5` or `CASE WHEN p THEN 1.5 ELSE UserID END`, an integer past 2^53 loses its last digits, which DuckDB keeps.
- A `parquet` export writes a DATE as a DATE. Exporting another typed column, or training `CREATE MODEL` on one, is a planning error. A CTE or query in `FROM` may hold any of them but the average of a DECIMAL: its readers know the types its columns have.

A query that reads any other column (another logical type, such as INTERVAL, FLOAT16, or a DECIMAL wider than 18 digits or in a FIXED_LEN_BYTE_ARRAY; a nested column; an unsigned integer its statistics do not prove) fails as it is planned, naming the column and its type, even where the footer alone would answer it. A column the query does not read may be of any type. A `'YYYY-MM-DD'` literal compared with a plain integer column means days since 1970-01-01.

## Outputs

### `json`

```json
{ "format": "json", "rowCap": 1000 }
```

Returns rows. Without a `LIMIT`, the coordinator stops at `rowCap` (default 1000; 0 for no cap).

### `parquet`

```json
{
  "format": "parquet",
  "bucket": "output",
  "prefix": "exports/hits/",
  "partitionBy": ["EventDate"],
  "targetFileBytes": 536870912,
  "targetRowGroupRows": 65536
}
```

Writes Parquet files, and then commits them by publishing `<prefix>_manifest.json`. The manifest lists every file with its size and task, and is how readers find them: the files themselves stay under the job's attempt keys (`_jobs/<jobId>/...`). A scan, filter or projection writes one file per scan task. An aggregate, sort or limit writes one file from the finalizer. `targetFileBytes` (default 512 MiB) guides the number of writers and is not a maximum.

`partitionBy` (optional) names output columns. Each scan task then writes one file per distinct value, under a Hive path such as `EventDate=15887/part-0.parquet`. The partition columns are in the path, not in the files, as Hive, Spark and DuckDB write them. Each manifest entry carries its `partitionValues` and `rows`. Path values are integers in decimal, text percent-encoded except `A-Z a-z 0-9 - _ .`, and `__HIVE_DEFAULT_PARTITION__` for null. Floating-point columns cannot partition, nor can a DATE, TIME, TIMESTAMP, DECIMAL or UUID column.

- It applies to a scan, filter or projection. With an aggregate, sort or limit, it is a planning error.
- A task keeps at most 8 files open. A new value past that closes the least recently used one, and a later row with that value starts another file in the same directory. Data clustered by the partition column (dates in ClickBench's `hits`, say) writes one file per value per task; scattered values write more, smaller files. A task fails if it would write more than 4096.
- Open files share a 16 MiB budget for rows not yet written: past it, the largest writes a row group early. Each file uploads in 5 MiB parts.

### `CREATE MODEL`

```json
{
  "sources": { "customers": { "bucket": "output", "key": "customers.parquet" } },
  "sql": "CREATE MODEL segments OPTIONS (model_type = 'kmeans', num_clusters = 12) AS SELECT income, spending FROM customers"
}
```

Trains k-means over numeric columns. Each scan loads its partition once and keeps it resident. The coordinator then runs the rounds, and commits each one so that a retry resumes from the last committed round. The model is written to `_models/{name}/model.json`. Options are `num_clusters` (32), `max_iterations` (100), `seed` (42) and `tolerance` (1e-4). `WCOL_RESIDENT_MEMORY_BYTES` on the node Worker caps a partition's feature storage (40 MiB by default).

k-means is the optional Cargo feature `kmeans`. The Workers' Wasm turns it on (`scripts/build-split-wasm.mjs`), so hosted and browser jobs train models. Native builds (`native_bench`, the `wcol` CLI, the container reducer) leave it off: there, `CREATE MODEL` fails planning as `refused`, saying WCOL was built without the `kmeans` feature. Build the `wcol` crate with `--features kmeans` to plan models natively.

## Attempts and output keys

Each attempt writes under `_jobs/<jobId>/...`, keyed by task and attempt, so a retry never overwrites the attempt before it. Publishing the result record or the manifest is the commit. Readers should read the manifest rather than list `_jobs/`.

When a job completes or fails, the coordinator sweeps its scratch in the background. It deletes every attempt output the published result does not name (earlier attempts' files, and the shards a single-file export concatenated), and any spill runs a failed task left. A job that fails while publishing keeps the files its staged manifest names, as its pointer may name them. The job's records stay: plan, timing, result and manifest. A sweep that fails is logged and leaves only objects no reader is pointed at.

## Errors

Every error carries an `errorClass`: `refused` (WCOL cannot run the job, such as unsupported SQL, or a key, value or row longer than it holds), `bad_input` (the request or its data is invalid, such as an unknown column or a result too large for a JSON answer), `retryable` (infrastructure failed), or `bug` (an invariant of WCOL broke). Planning errors return `400` with `{ "error", "errorClass" }`, and the job is not retried. A reused `idempotencyKey` or `jobId` with a different body, or a `CREATE MODEL` whose model already exists, returns `409`. A failed task fails its attempt. Only a `retryable` failure runs the job again as a new attempt, up to three attempts in all; any other, and a stall (an attempt that makes no progress, a `bug`), fails the job at once. A job that fails reports `failed` with the last error and its `errorClass`; a synchronous `json` request that fails gets `500` with `{ "jobId", "error", "errorClass" }`.
