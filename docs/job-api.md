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

- `sources` names the job's one table and maps it to its data: `{ "bucket", "key" }`, `{ "bucket", "keys": [...] }` (several objects with one schema, read as one table), one URL `{ "key": "https://..." }`, or several URLs `{ "keys": ["https://...", ...] }`. A prefix or a glob is not a source. `bucket` names an R2 binding: `output`, or one jobs only read, `lake` being the binding `R2_LAKE` ([deploy](deploy.md#iceberg-catalogs)). Exports go to `output` alone. A source may also declare `"types": { "EventDate": "DATE", "EventTime": "TIMESTAMP_S" }`: a plain INT32 of days read as a DATE, a plain INT64 of seconds as a TIMESTAMP, as a view's casts would ([Column types](#column-types)).
- A source may instead be an [Iceberg table](#iceberg-tables): `{ "iceberg": { "catalog": "main", "namespace": "sales", "table": "orders" } }`.
- `sql` is the query. What it may hold is under [Queries](#queries). It is optional for a Parquet export, which without it copies every row and column. `FROM` names the table in `sources`.
- `idempotencyKey` is optional. A repeated key with the same body returns the first job as `GET /jobs/{jobId}` does, with `"idempotent": true` (and a finished `json` job's rows under `result`), instead of starting another; with a different body it answers `409`.
- `jobId` is optional and names the job (it must match `[A-Za-z0-9_-]{1,64}`, or the request gets `400`). Without it, the job id comes from `idempotencyKey`, or is random. Reusing a `jobId` with a different body answers `409`.

### Iceberg tables

`catalog` is a name the deployment gives an Iceberg REST catalog, such as R2 Data Catalog ([deploy](deploy.md#iceberg-catalogs)); a request never holds a catalog's URL or token. `namespace` is a name, or a list of them for a nested one, outermost first. The source takes no other field: the table types its own columns.

A job reads the snapshot that is current when it is submitted, to its end: its data files are pinned as any source is. Columns are matched to the files by field id, so a renamed column reads under its name now, and a column added after a file was written is NULL there. Rows deleted by deletion vectors or by position-delete files are left out; compacting the table still makes it faster to read. The coordinator reads the position-delete files, so where they are ZSTD, its Wasm needs that codec, as the nodes' does.

A query of one table skips the data files its `WHERE` rules out by the least and greatest values the table's metadata gives, for integer, date, time and timestamp columns: it reads neither their footers nor their pages. A query with a subquery or a `JOIN` reads every file's footer, and skips by row group from there.

WCOL refuses a table, saying why, rather than answer from part of it:

- one with equality deletes, or with more than 4,194,304 rows deleted and not yet compacted away;
- one whose data files are not Parquet, are encrypted, hold no field ids, or lie in a bucket the catalog does not list;
- one with a column whose type was widened after some files were written, or whose default fills older files.

A column of a nested type is refused only when a query reads it.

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

## Queries

WCOL runs DuckDB's SQL and gives the answer DuckDB 2.0.1 gives, but for three [differences](#differences-from-duckdb). It refuses what it cannot run or cannot prove right, with a message that says why (`errorClass` `refused`); what no list here names is refused too. "Native only" marks what the native host runs and Workers and browsers refuse.

### `FROM` and joins

A job has one source table, so a join is of that table with itself, or of queries that read it.

Runs:

- The table, a `WITH` query, or a query in brackets, `(SELECT …) AS t (a, b)`.
- `INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI` and `ANTI JOIN … ON`, several in one query: native only. `ON` needs an equality of the two sides, and may add conditions with `AND`.
- `INNER` and `LEFT JOIN` everywhere, where both sides group the table by the join's keys, or an inner join's one side selects only the one column it groups by.
- `CROSS JOIN` with a query of one row, or (native only) with an equality of the two sides in `WHERE`.

Refused:

- `ON` with no equality, or with it inside an `OR`: every pair of rows would have to be compared.
- An equality of floats or of two types between the sides.
- `USING`, `NATURAL`, `ASOF`, `POSITIONAL` and `LATERAL` joins, and tables separated by commas.
- `SELECT *` of a join. In a `SEMI` or `ANTI JOIN`, name each column with its table.
- `VALUES`, `UNNEST`, `PIVOT`, `USING SAMPLE`, table functions, and a table's name in another case.

### Set operations, `WITH` and nested queries

- Runs: `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` of at most 32 queries, an integer beside a float as a float; and `WITH` queries and queries in `FROM`, at most 16 with the subqueries.
- Refused: two other types in one column; `INTERSECT ALL`, `EXCEPT ALL` and `BY NAME`; `SELECT *` of the table but in `UNION ALL`; `WITH RECURSIVE` and `AS MATERIALIZED`; a `SELECT` without `FROM`, unless each item is a subquery's value.

### Subqueries

Runs:

- `x [NOT] IN (SELECT …)` in a condition, and a value `(SELECT …)` in `SELECT`, `WHERE` or `HAVING`. A value of no rows is NULL, and one of several is an error.
- A value that depends on the outer row by equalities, if it is an aggregate: `(SELECT MAX(n) FROM hits b WHERE b.k = a.k)`.
- `[NOT] EXISTS` that depends on the outer row by equalities, and by inequalities beside them; `EXISTS` by one inequality alone.

The last two are native only, unless the outer query groups by the columns compared, or an `EXISTS` compares only one column.

Refused:

- `ANY`, `ALL` and `(a, b) IN (SELECT …)`.
- `EXISTS`, or an `IN` that depends on the outer row, inside an `OR`; `EXISTS` in `SELECT` or in a query that joins.
- `EXISTS` of an aggregate, or with `OFFSET` or `LIMIT 0`.
- A value that depends on the outer row by an inequality, or that may be several rows, such as `… ORDER BY id LIMIT 1`.
- A subquery of a `TIME`, `TIMESTAMP`, `DECIMAL` or `UUID` column.
- `NOT IN` of more than 4 MiB of values (about 65,000 numbers) with a NULL among them.
- `GROUP BY` or `HAVING` of an alias beside several subqueries that depend on the outer row. Write the expression out.

### Window functions

- Runs: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`, also within expressions and over aggregates, `RANK() OVER (ORDER BY COUNT(*) DESC)`; any `ROWS` frame, and a `RANGE` frame from the partition's start to the current row or the partition's end.
- Refused: `NTILE`, `NTH_VALUE`, `PERCENT_RANK` and `CUME_DIST`; `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `MIN` and `MAX` of a text; `SUM` and `AVG` of a `DECIMAL`; `DISTINCT`, `FILTER`, `IGNORE NULLS`, `GROUPS`, other `RANGE` frames and the `WINDOW` clause; `QUALIFY`, or a window in `WHERE`. For the last two, compute the window in a query in `FROM` and filter outside.

### Aggregates, `ORDER BY` and `LIMIT`

- Runs: any number of `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(DISTINCT x)` (in the browser, of one column a query) and, of numbers, `APPROX_COUNT_DISTINCT`; `GROUP BY` and `ORDER BY` of columns, expressions, aliases and positions; `HAVING`, `SELECT DISTINCT`, `LIMIT` and `OFFSET`. NULLs sort last, with `DESC` too. Rows that `ORDER BY` leaves tied come in any order.
- Refused: every other aggregate, such as `MEDIAN`, `STDDEV`, `ANY_VALUE`, `ARG_MAX` and `STRING_AGG`; `SUM(DISTINCT x)`, `AVG(DISTINCT x)` and `COUNT(DISTINCT (a, b))`; `FILTER (WHERE …)`, for which write `SUM(CASE WHEN … THEN 1 ELSE 0 END)`; `GROUP BY ALL`, `ROLLUP`, `CUBE`, `GROUPING SETS` and `DISTINCT ON`; `HAVING` without `GROUP BY`; `NULLS FIRST`, `NULLS LAST` and `ORDER BY ALL`; a position after a `*`.

`WHERE` reads the table's columns, not the aliases of `SELECT`. Where an alias and a column share a name, `ORDER BY` of the name alone and `HAVING` outside an aggregate read the alias, unless the query groups by that column. Everything else reads the column.

### Expressions

Runs:

- `+`, `-`, `*`, `/`, `%`, `ABS`, `SIGN`, `ROUND`, `FLOOR`, `CEIL`, `GREATEST`, `LEAST`.
- `CASE WHEN`, `IF`, `COALESCE`, `IFNULL`, `NULLIF`; casts of numbers to `INTEGER`, `BIGINT` and `DOUBLE`, and of integers to `VARCHAR`.
- `LENGTH`, `LOWER`, `UPPER`, `TRIM`, `LTRIM`, `RTRIM`, `LEFT`, `RIGHT`, `SUBSTRING`, `REPLACE`, `REGEXP_REPLACE`, `STRPOS`, `CONCAT`, `CONCAT_WS`, `||`.
- `EXTRACT`, `DATE_TRUNC`, `EPOCH`, `YEAR`, `MONTH` and the like, and `DATE_DIFF` in days, months, quarters or years ([Column types](#column-types)).
- In conditions: comparisons, `BETWEEN`, `IN`, `IS NULL`, `AND`, `OR`, `NOT`, `LIKE`, `ILIKE`, `CONTAINS`, `STARTS_WITH`, `ENDS_WITH`, `REGEXP_MATCHES`, `~` and `SIMILAR TO`.

Refused:

- `ROUND`, `FLOOR`, `CEIL`, `SIGN`, `%` and casts to an integer of a number such as `x * 0.35`, which DuckDB computes in decimal digits and WCOL in a double: the two may fall on either side of a tie. Write `CAST(x AS DOUBLE) * 0.35`.
- Arithmetic and functions of a `DECIMAL` or of its `SUM`, and `HAVING` of that `SUM`.
- A text compared with a number, even in quotes: `id = '1'`.
- Casts of a text to a number or of a float to a text, casts to `DECIMAL`, and `TRY_CAST`.
- `CASE x WHEN 1 THEN …`: write `CASE WHEN x = 1 THEN …`.
- A comparison, `LIKE`, `TRUE` or `NULL` as a column of the answer: write `CASE WHEN a > b THEN 1 ELSE 0 END`.
- `\d`, `\w`, `\s`, `\b` and `\p` in a regular expression, for which write `[0-9]` and the like; flags; `LIKE` of a column's pattern.
- `IS DISTINCT FROM`, `* EXCLUDE`, `* REPLACE`, `COLUMNS`, `INTERVAL` and every other function, such as `SQRT`, `POWER`, `SPLIT_PART`, `REGEXP_EXTRACT`, `STRFTIME` and `HASH`.

### Differences from DuckDB

- A number written with a point is a DOUBLE, where DuckDB makes it a DECIMAL. So `x * 0.35 = 1.05` is false for `x = 3`, where DuckDB finds it true: compare with a range instead. A `DECIMAL` column itself compares exactly.
- Beside such a number, as in `UserID + 0.5` or `CASE WHEN p THEN 1.5 ELSE UserID END`, an integer past 2^53 loses its last digits, which DuckDB keeps.
- An integer `% 0` is NULL, where DuckDB fails the query.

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

k-means is the optional Cargo feature `kmeans`. The Workers' Wasm turns it on (`scripts/build-split-wasm.mjs`), so hosted jobs train models. The browser refuses `CREATE MODEL`: nothing there keeps the training rows between rounds. Native builds (`native_bench`, the `wcol` CLI, the container reducer) leave it off: there, `CREATE MODEL` fails planning as `refused`, saying WCOL was built without the `kmeans` feature. Build the `wcol` crate with `--features kmeans` to plan models natively.

## Attempts and output keys

Each attempt writes under `_jobs/<jobId>/...`, keyed by task and attempt, so a retry never overwrites the attempt before it. Publishing the result record or the manifest is the commit. Readers should read the manifest rather than list `_jobs/`.

When a job completes or fails, the coordinator sweeps its scratch in the background. It deletes every attempt output the published result does not name (earlier attempts' files, and the shards a single-file export concatenated), and any spill runs a failed task left. A job that fails while publishing keeps the files its staged manifest names, as its pointer may name them. The job's records stay: plan, timing, result and manifest. A sweep that fails is logged and leaves only objects no reader is pointed at.

## Errors

Every error carries an `errorClass`: `refused` (WCOL cannot run the job, such as unsupported SQL, or a key, value or row longer than it holds), `bad_input` (the request or its data is invalid, such as an unknown column or a result too large for a JSON answer), `retryable` (infrastructure failed), or `bug` (an invariant of WCOL broke). Planning errors return `400` with `{ "error", "errorClass" }`, and the job is not retried. A reused `idempotencyKey` or `jobId` with a different body, or a `CREATE MODEL` whose model already exists, returns `409`. A failed task fails its attempt. Only a `retryable` failure runs the job again as a new attempt, up to three attempts in all; any other, and a stall (an attempt that makes no progress, a `bug`), fails the job at once. A job that fails reports `failed` with the last error and its `errorClass`; a synchronous `json` request that fails gets `500` with `{ "jobId", "error", "errorClass" }`.
