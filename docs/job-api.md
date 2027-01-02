<a id="job-api"></a>

# The Cloudflare API

Once WCOL runs [on your Cloudflare account](deploy.md), you send it queries over HTTP. Set its address and your token first:

```sh
export WCOL_URL=https://wcol-coordinator.YOUR-SUBDOMAIN.workers.dev
export WCOL_API_TOKEN=YOUR-TOKEN
```

This asks for an answer as JSON, from the file `hits.parquet` in your R2 bucket:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 3",
  "output": { "format": "json" }
}' | jq -c '{columns, rows}'
```

```json
{"columns":["RegionID","n"],"rows":[[229,235008],[2,89540],[1,21015]]}
```

Each request to `/jobs` starts a job. A small job answers at once, as here. A longer one gives you an id to [follow](#follow-a-job). To get Parquet files instead of JSON, see [Write Parquet](transform.md).

## Request

`POST /jobs` takes a JSON object of at most 256 KiB:

| Field | Meaning |
|---|---|
| `sources` | Each table's name, and the files it is made of |
| `sql` | The query. [Queries](queries.md) shows what it may hold |
| `output` | `{ "format": "json" }`, or [a Parquet output](transform.md) |
| `jobId` | Your own name for the job: up to 64 letters, digits, `_` and `-`, and not `shared_` first. Without it, WCOL makes one up |
| `idempotencyKey` | Any text that is yours alone, so that [a repeated request](#send-a-request-again) does not start a second job |

There are a few [settings](#tuning) too. Most jobs do not need them.

A job reads one table or several. `CREATE MODEL`, and a Parquet output without `sql`, take one. A table's source is one of these:

- `{ "bucket": "output", "key": "hits.parquet" }` is one file. `output` is always the bucket's name here: it stands for the R2 bucket that you deployed with.
- `{ "bucket": "output", "keys": ["a.parquet", "b.parquet"] }` is several files with the same columns, read as one table. List each file. There are no wildcards.
- `{ "key": "https://…" }` is a file at a URL. This is off until you [allow the host](deploy.md#settings).
- `{ "iceberg": { "catalog": "main", "namespace": "sales", "table": "orders" } }` is an [Iceberg table](#iceberg-tables).

In a shell, a query with text in single quotes ends the quotes around the request. Put the request in a file then, and send it with `-d @job.json`.

If a file keeps [dates as plain numbers](command.md#dates-kept-as-numbers), say so in its source, with `"types": { "EventDate": "DATE", "EventTime": "TIMESTAMP_S" }`.

## Iceberg tables

First [build WCOL with Iceberg and set up the catalog](deploy.md#iceberg-catalogs). A request then names it, and never holds its address or token. `namespace` is a name, or a list of names if one is inside another, with the outermost first.

A job reads the table as it was when the job was sent:

- Rows that were deleted are left out, whether by deletion vectors or by position-delete files.
- A column that was renamed has its new name in every file. One that was added later is `NULL` in older files.
- Data files that the query's conditions rule out are not read, by their partitions and by the least and greatest values the table's metadata gives. The conditions can compare text, whole numbers, dates, times or timestamps, or match the start of a text with `LIKE`. Partitions by `bucket` rule out nothing.
- In a query that reads the table more than once, as with a subquery or a join, a file is not read if every use of the table rules it out. In a join, name the column with its table, as in `orders.day`.

WCOL refuses a table that it cannot read in full, and says why:

- It has equality deletes. Compacting the table removes them.
- Its metadata, deletes included, is over 16 MiB, or takes over 40 MiB of memory once read. A table may have about 50,000 data files, 12,000 snapshots or 1.3 million deleted rows. To make its metadata smaller, expire old snapshots, rewrite its manifests and compact its deletes.
- A data file is not Parquet, is encrypted, has no field ids, or is in a bucket that the catalog's settings do not list.
- A column's type was widened after some files were written, or older files need its default value.
- A data file leaves out a column whose value its partition holds, as a table moved from Hive may have.

A nested column is refused only if the query reads it.

### Append to a table

A job can add its result to a table that exists, instead of writing Parquet files of its own:

```json
{
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT RegionID AS region, COUNT(*) AS hits FROM hits GROUP BY RegionID",
  "output": {
    "format": "iceberg",
    "iceberg": { "catalog": "main", "namespace": "sales", "table": "regions" },
    "mode": "append"
  }
}
```

`mode` must be `"append"`: WCOL does not create, replace, overwrite or delete from a table. The catalog's token must be allowed to write. `targetFileBytes` and `targetRowGroupRows` work as for [Parquet](transform.md). The job answers at once with its id. When it completes, its status has `outputRows`, `outputObjects` (the data files added), `outputBytes` and `snapshotId`. A result without rows adds no snapshot.

The result's columns are matched to the table's by name, and their types must be the table's. WCOL converts nothing. `CAST` to `BIGINT` or `DOUBLE` fits a `long` or `double` column:

| Table | The result's column |
| --- | --- |
| `boolean`, `int`, `long`, `float`, `double` | `BOOLEAN`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE` |
| `string` | text, which must be UTF-8 |
| `date` | a date |
| `timestamp`, `timestamptz` | a time in microseconds, without or with a time zone |

An `int` or `float` column takes only a source column of that type, as it is: WCOL computes whole numbers in 64 bits, `CAST(… AS INTEGER)`, `COUNT` and `MIN` among them, and fractions as `DOUBLE`. Make the table's column `long` or `double` for those.

A column of the table that the result lacks is `NULL` in the new rows.

WCOL refuses, and leaves the table as it was, when:

- The table is partitioned, has a sort order, is encrypted, or has a format version other than 2 or 3.
- The result has a column that the table does not, or lacks one that the table requires or gives a default.
- A type differs, or is one that WCOL cannot write: decimals, `time`, `uuid`, `binary`, `fixed` and nested types.
- A required column would get a `NULL`.
- The table's schema, partitioning, sort order or location changed while the job ran.
- Its metadata is over the limits that [reading](#iceberg-tables) has. An append reads the metadata of every snapshot, and the list of manifests, but not the manifests.

Most of these are answered before the job runs. A query that runs in several steps is checked at its last one, and a `NULL` in a required column when it is met: then the job fails.

The new files are in the table's data folder, so their bucket and the metadata's must be in the catalog's `buckets`. The snapshot lists the column counts and, but for `float`, `double` and `string`, their least and greatest values.

If another writer commits first, WCOL builds its commit again on theirs, without writing the data again. If the catalog does not answer a commit, WCOL looks in the table for the job's snapshot before it sends another, so the rows are added once. If a job's error names a snapshot id, the job failed while it was committing: **look for that snapshot in the table before you send another job**, as the catalog may still have applied the commit. Another job with the same query appends again, so give the request an [`idempotencyKey`](#send-a-request-again) if you may have to repeat it.

A job that fails, or is run again, can leave files that no snapshot lists, in the table's `data` and `metadata` folders, with names that start with `wcol-` and `snap-`. Readers do not see them. Your catalog's removal of orphan files deletes them.

## Follow a job

A job for JSON has 10 seconds to answer in the same request. After that, and always for Parquet, the request returns `202` with the job's id, and the job goes on. `GET /jobs/{jobId}` says how it is doing, by the id in the answer or by your own:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "jobId": "regions",
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID",
  "output": { "format": "parquet", "bucket": "output", "prefix": "regions/" }
}'
```

```json
{"jobId":"shared_regions","kind":"parquet","state":"accepted"}
```

An id that starts with `shared_` is of a job that runs on [the objects that jobs share](deploy.md#after-a-query). A job that comes while another runs there has objects of its own, and its id stays as you gave it.

```sh
until curl -s "$WCOL_URL/jobs/regions" -H "Authorization: Bearer $WCOL_API_TOKEN" |
  jq -e '{jobId, state, error} | select(.state == "completed" or .state == "failed")'
do sleep 1; done
```

```json
{
  "jobId": "shared_regions",
  "state": "completed",
  "error": null
}
```

`state` is `accepted`, `running`, `completed` or `failed`. The same answer holds:

- for a finished JSON job, the `columns` and `rows`, under `result`, or `"resultKept": false` when [its rows were not kept](#rows-that-were-not-kept);
- for a finished Parquet job, the number of files in `outputObjects` and their size in `outputBytes`;
- for a failed job, `error` and `errorClass` ([errors](#errors));
- how long each part took in `stages`, and what the job read in `usage`. Both are of the attempt in `timingAttempt`, and are written after it ends: until that is the job's `executionAttempt`, they are an earlier attempt's.

## From JavaScript

This function sends a query and waits for its rows:

```js
const { WCOL_URL, WCOL_API_TOKEN } = process.env;

async function call(path, body) {
  const response = await fetch(WCOL_URL + path, {
    method: body ? "POST" : "GET",
    headers: { Authorization: `Bearer ${WCOL_API_TOKEN}` },
    body: body && JSON.stringify(body),
  });
  const answer = await response.json();
  if (!response.ok) throw new Error(answer.error);
  return answer;
}

async function query(sql) {
  const sources = { hits: { bucket: "output", key: "hits.parquet" } };
  let job = await call("/jobs", { sources, sql, output: { format: "json" } });
  while (job.state === "accepted" || job.state === "running") {
    await new Promise((done) => setTimeout(done, 1000));
    job = await call(`/jobs/${job.jobId}`);
  }
  if (job.state === "failed") throw new Error(job.error);
  return job.rows ?? job.result.rows;
}

console.log(await query("SELECT COUNT(*) AS views, COUNT(DISTINCT UserID) AS users FROM hits"));
```

```text
[ [ 500000, 34565 ] ]
```

Keep the token on a server. A page that holds it gives it to everyone who opens the page.

## Send a request again

If a request fails on the way, you cannot tell whether its job started. Give the request an `idempotencyKey`, and you can send it again. The first request starts the job. Every later one with the same key returns that job, as `GET /jobs/{jobId}` does, with `"idempotent": true`.

A `jobId` of your own works the same way. If the rest of the request is different, both answer `409`.

<a id="rows-that-were-not-kept"></a>

A JSON job that is quick answers its rows on the request, and stores them after. If the request fails on the way and that write fails too, or you delete the job's files, the job is `completed` and its rows are gone. The job, and every repeat of its request, then has `"resultKept": false` and no `result`. Send the query as a new job, with another `idempotencyKey` or `jobId`.

<a id="attempts-and-output-keys"></a>

## Attempts

If Cloudflare fails while a job runs, WCOL runs the job again, up to three times in all. It does not try again after an error in the query or the data, because the outcome would be the same.

Each attempt writes its files under names of its own. A result counts only once the whole job is done, so you never see half of one.

## Stop a job

A job cannot be paused or cancelled gently. It can be stopped hard: it ends at once, and WCOL forgets it. This needs a second secret, `WCOL_SHUTDOWN_SECRET`, which you set [as you set the token](deploy.md#4-set-a-token):

```sh
curl -s "$WCOL_URL/admin/shutdown" -H "x-wcol-shutdown: $WCOL_SHUTDOWN_SECRET" \
  -d '{ "jobIds": ["regions"] }' | jq -c '{jobIds, errors}'
```

```json
{"jobIds":["shared_regions","regions"],"errors":0}
```

Name the jobs. Without `jobIds`, this stops every job that has files in the bucket. Files that a job has written stay there.

## Errors

An error is a JSON object with an `error` in words and an `errorClass`:

| `errorClass` | Meaning |
|---|---|
| `refused` | WCOL does not run this query, or the data is outside its limits |
| `bad_input` | The request or the data is wrong, such as an unknown column, a missing file, or text that is not SQL |
| `retryable` | Something in Cloudflare failed. Sending the job again may work |
| `bug` | A mistake in WCOL. Please [report it](https://github.com/davidgtonge/wcol/issues) |

WCOL reads a part of SQL, so most SQL it stops at is `refused`: it may be valid SQL that WCOL does not run. Text that DuckDB's parser refuses too is `bad_input`, and its `error` starts `invalid sql:`. That covers a string, a quoted name or a `/*` comment that never ends, an empty quoted name `""`, a backslash outside a string, and a `CASE` with no `WHEN`.

The status follows the class, whether the job failed before it started or after. An error from a job that started has its `jobId` too. Five statuses say more than the class: `401`, `403`, `404` and `409` are `bad_input`, and `413` is `refused`.

| Status | When |
|---|---|
| `400` | The request, the query or a source is not right (`bad_input`) |
| `401` | The token is missing or wrong, or you have not [set one](deploy.md#4-set-a-token) |
| `403` | `/admin/shutdown` without its secret |
| `404` | There is no such job |
| `409` | The `jobId` or `idempotencyKey` was used before with another request, or a model of that name exists |
| `413` | The request is larger than 256 KiB |
| `422` | WCOL does not run this query, or the data is outside its limits (`refused`) |
| `500` | A mistake of WCOL's (`bug`), or a setting that it cannot read |
| `503` | Something in Cloudflare failed (`retryable`). See below before you send the job again |

After a `503`, look for a `jobId` in the answer. With one, the job was stored and has failed: the same `jobId` returns that failed job, so send the request with a new `jobId`. Without one, you cannot tell whether a job started: send the request with an [`idempotencyKey`](#send-a-request-again), so that a repeat cannot start a second job. A job that appends to a table may have added its rows before it failed, and another job appends again: [look in the table first](#append-to-a-table).

A query that WCOL does not run:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT STRING_AGG(Title) FROM hits",
  "output": { "format": "json" }
}' | jq .
```

```json
{
  "error": "plan job: sql is not supported by the planner: unsupported sql: a function WCOL does not compute",
  "errorClass": "refused"
}
```

<a id="json"></a>

## Limits

- A JSON answer stops at 1000 rows and says `"truncated": true`. Set `"rowCap"` in `output` for more, or to `0` for all.
- A JSON answer can be 1 MiB. Ask for [Parquet](transform.md) if yours is larger.
- A name of a file in the bucket can have letters, digits and `. _ = % - /`, and no spaces.
- Finished jobs are not removed. Their records stay until you delete them.

`WCOL_JSON_MAX_BYTES` and `WCOL_JOB_SYNC_MS`, among [the settings](deploy.md#settings), change the 1 MiB and the 10 seconds.

## Tuning

WCOL decides all of this by itself. These fields of the request overrule it:

| Field | Meaning |
|---|---|
| `maxNodes` | The most scans at once (32) |
| `minBytesPerNode` | The least that a scan should read. A small file then stays on few scans (64 KiB) |
| `hashReducers` | How many reducers, in place of WCOL's estimate. A query with `COUNT(DISTINCT)` of several columns has this many for each, at most `WCOL_MAX_REDUCERS` in all |
| `reducers` | Where reducers run: `"auto"`, `"node"` for Durable Objects or `"container"`. With `"auto"`, a query with few groups merges them on a Durable Object, and any other starts 64 to 128 containers, which then [wait for the next query](deploy.md). On your own machine, where there are no containers, it uses Durable Objects |
| `reducerInstance` | The size of those containers: `lite`, `basic` (the default), or `standard-1` to `standard-4` |
| `targetGroupBytes` | How large a reducer's table of groups may grow before it writes some of them to R2 |
| `groupSpill` | `false` refuses a query that groups on reducers, which write groups to R2 when their memory is full |
| `fingerprintRows` | The fewest rows a query reads for WCOL to [group a text column by its fingerprint](sql.md#aggregates-order-by-and-limit) (8 million) |
| `now` | The time that `CURRENT_TIMESTAMP` and `CURRENT_DATE` give, in whole microseconds since 1970 in UTC. Without it, that is when WCOL accepted the job |
| `maxActiveIngress` | How many scans a reducer reads from at once, 1 to 64 |

[How it works](https://wcol.dev/how-it-works/) explains scans and reducers.

## Routes

| Route | Answer |
|---|---|
| `POST /jobs` | Starts a job |
| `GET /jobs/{jobId}` | A job's state, and its result once it is done |
| `GET /jobs/{jobId}/live` | The job's tasks as they run. The console reads this |
| `GET /` | The console, a page to send queries from and watch them run |
| `GET /version` | Which deploy is live. The deploy command reads this |
| `POST /admin/shutdown` | [Stops jobs](#stop-a-job) |

All `/jobs` routes need the token.

## Create model

`CREATE MODEL` groups rows into clusters, with k-means over columns of numbers:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d @- <<'END'
{
  "jobId": "screens",
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "CREATE MODEL screens OPTIONS (model_type = 'kmeans', num_clusters = 3) AS SELECT ResolutionWidth, ResolutionHeight FROM hits"
}
END
```

```json
{"jobId":"shared_screens","kind":"model","state":"accepted"}
```

The job writes the model to `_models/screens/model.json` in the bucket. The options are `num_clusters` (32 unless set), `max_iterations` (100), `seed` (42) and `tolerance` (0.0001). Only Cloudflare trains models.

<a id="queries"></a>
<a id="from-and-joins"></a>
<a id="set-operations-with-and-nested-queries"></a>
<a id="subqueries"></a>
<a id="window-functions"></a>
<a id="aggregates-order-by-and-limit"></a>
<a id="expressions"></a>
<a id="differences-from-duckdb"></a>
<a id="column-types"></a>

## SQL and types

These have their own pages now: [Queries](queries.md) for a tour and the [differences from DuckDB](queries.md#differences-from-duckdb), and [SQL in full](sql.md) for every rule and the [column types](sql.md#column-types).

<a id="outputs"></a>
<a id="parquet"></a>

## Parquet output

This has its own page too: [Write Parquet](transform.md).
