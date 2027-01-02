# Write Parquet

A query's answer can be Parquet files in place of JSON. So you can filter, reshape or sum up large files, and query the result again.

The command, [Python](python.md#write-an-answer-as-parquet) and Cloudflare write Parquet. In the browser, the answer is always JSON.

## On your machine

Add `--output` to [the command](command.md), and the answer goes to a file. This one counts the users of each region:

```sh
wcol hits_subset_500k.parquet \
  "SELECT RegionID, COUNT(DISTINCT UserID) AS users FROM hits GROUP BY RegionID" \
  --output totals.parquet
wcol totals.parquet "SELECT RegionID, users FROM hits ORDER BY users DESC LIMIT 3"
```

```json
{"columns":["RegionID","users"],"rows":[[229,13529],[2,5575],[208,1375]]}
```

- `--output FILE` writes one file, however many threads wrote its rows.
- `--output FOLDER/`, with a `/` at the end, writes a folder of files, one for each task that writes: fewer, larger files where little memory leaves room for fewer tasks. With `ORDER BY`, their names are in the order of the rows: `part-00000.parquet` has the first. A sorted folder has up to a file for each thread, as far as the [memory budget](command.md#memory-and-threads) has room to sort that many at once. For fewer, give `--target-file-bytes`.
- `--output FOLDER --partition-by COLUMN` writes [a folder for each value](#a-folder-for-each-value).

What to expect:

- The name must be new, and the folder it goes in must be there. Nothing is replaced.
- The name appears only when every file is complete, so a file that is there is whole. If the query fails, or you stop it, nothing is left.
- The rows, bytes and files written go to standard error, after the time.
- One file of several gigabytes takes longer than a folder of the same rows. While it is written, it needs disk space for most of them twice.
- An `ORDER BY` without a `LIMIT` holds all the rows in memory.

### From CSV

A [CSV file](command.md#csv-files) becomes a Parquet file in the same way, with every row and column:

```sh
printf 'name,city,joined\nAda,London,2024-03-01\nLin,Taipei,2025-07-19\n' > people.csv
wcol people.csv "SELECT * FROM hits" --output people.parquet
wcol people.parquet "SELECT city, joined FROM hits WHERE name = 'Lin'"
```

```json
{"columns":["city","joined"],"rows":[["Taipei","2025-07-19"]]}
```

This takes little memory, even for a large file: [how little](csv.md#converting-to-parquet).

## On Cloudflare

These examples use the address and token from [the Cloudflare API](job-api.md), and a bucket called `my-bucket`. This one counts the users of each region:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "jobId": "totals",
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT RegionID, COUNT(DISTINCT UserID) AS users FROM hits GROUP BY RegionID",
  "output": { "format": "parquet", "bucket": "output", "prefix": "exports/totals/" }
}'
```

```json
{"jobId":"shared_totals","kind":"parquet","state":"accepted"}
```

The job goes on after the request returns. Ask until it is done:

```sh
until curl -s "$WCOL_URL/jobs/totals" -H "Authorization: Bearer $WCOL_API_TOKEN" |
  jq -ce '{state, error, outputObjects} | select(.state == "completed" or .state == "failed")'
do sleep 1; done
```

```json
{"state":"completed","error":null,"outputObjects":1}
```

### Find the files

The files are not under your `prefix`. What is there is one small file, `_manifest.json`, which lists them:

```sh
npx wrangler r2 object get my-bucket/exports/totals/_manifest.json --pipe --remote |
  jq '{layout, parts: [.parts[] | {objectKey, bytes}]}'
```

```json
{
  "layout": "partitioned",
  "parts": [
    {
      "objectKey": "_jobs/shared_totals/1200000000000000/1/part.parquet",
      "bytes": 9323
    }
  ]
}
```

WCOL writes the manifest last, when every file is complete. So if the manifest is there, the result is whole. If the job failed, there is no manifest.

- The files themselves are under `_jobs/`, in a folder named after the id in the answer. If you set a rule in R2 that deletes old files, keep `_jobs/` out of it, or copy the files first.
- Use a new `prefix` for each result. A job whose `prefix` already has a manifest fails with `bad_input`, and changes nothing.

### Query the result

Pass the files in the manifest to the next query as its source:

```sh
KEYS=$(npx wrangler r2 object get my-bucket/exports/totals/_manifest.json --pipe --remote |
  jq -c '[.parts[].objectKey]')
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "sources": { "regions": { "bucket": "output", "keys": '"$KEYS"' } },
  "sql": "SELECT RegionID, users FROM regions ORDER BY users DESC LIMIT 3",
  "output": { "format": "json" }
}' | jq -c '{columns, rows}'
```

```json
{"columns":["RegionID","users"],"rows":[[229,13529],[2,5575],[208,1375]]}
```

Other programs can read them too. They are ordinary Parquet files.

### One file or several

| The query | It writes |
|---|---|
| Picks rows and columns | A file for each scan |
| Picks rows and columns from a `JOIN` | A file for each task that joins |
| Has `GROUP BY` or an aggregate | One file. If WCOL expects a large result, a file for each reducer |
| Has `ORDER BY` or `LIMIT` | One file |

To decide yourself, add one of these to `output`:

- `"layout": "single-file"` writes one file, whatever the query. WCOL refuses it beside [`partitionBy`](#a-folder-for-each-value), which writes one or more for each value.
- `"layout": "partitioned"` lets it write several.
- `"targetFileBytes"` is the size to aim for, 512 MiB unless set. It is not a limit: files can come out smaller or larger.

### Sorted files

With `ORDER BY`, the rows in the file are in order. For a large result, add `"layout": "partitioned"`. WCOL then sorts on several machines and writes several files. Each one is sorted, and they are in order too: the first file in the manifest has the first rows.

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "jobId": "sorted",
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT EventTime, UserID, URL FROM hits ORDER BY EventTime",
  "output": { "format": "parquet", "bucket": "output", "prefix": "exports/sorted/",
    "layout": "partitioned" }
}'
```

```json
{"jobId":"shared_sorted","kind":"parquet","state":"accepted"}
```

```sh
until npx wrangler r2 object get my-bucket/exports/sorted/_manifest.json --pipe --remote \
  2>/dev/null | jq -ce '.parts[] | {objectKey, bytes}'
do sleep 1; done
```

```json
{"objectKey":"_jobs/shared_sorted/0200000000000000/1/part.parquet","bytes":25520535}
{"objectKey":"_jobs/shared_sorted/0300000000000000/1/part.parquet","bytes":22718567}
```

### Join small files

Without `sql`, a job copies every row and column. Give it several files and `"layout": "single-file"`, and they become one. This joins the two files from above:

```sh
KEYS=$(npx wrangler r2 object get my-bucket/exports/sorted/_manifest.json --pipe --remote |
  jq -c '[.parts[].objectKey]')
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "jobId": "joined",
  "sources": { "hits": { "bucket": "output", "keys": '"$KEYS"' } },
  "output": { "format": "parquet", "bucket": "output", "prefix": "exports/joined/",
    "layout": "single-file" }
}'
```

```json
{"jobId":"shared_joined","kind":"parquet","state":"accepted"}
```

```sh
until npx wrangler r2 object get my-bucket/exports/joined/_manifest.json --pipe --remote \
  2>/dev/null | jq -ce '.parts[] | {objectKey, bytes}'
do sleep 1; done
```

```json
{"objectKey":"_jobs/shared_joined/0000000000000000/1/part.parquet","bytes":48239006}
```

## A folder for each value

`partitionBy`, or `--partition-by` of the command, splits the rows by the value of a column, and puts the value in the file's name. Tools such as Hive, Spark and DuckDB know these names. On Cloudflare:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "jobId": "split",
  "maxNodes": 1,
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT RegionID, UserID, EventTime FROM hits WHERE RegionID IN (1, 2, 229)",
  "output": { "format": "parquet", "bucket": "output", "prefix": "exports/split/",
    "partitionBy": ["RegionID"] }
}'
```

```json
{"jobId":"shared_split","kind":"parquet","state":"accepted"}
```

```sh
until npx wrangler r2 object get my-bucket/exports/split/_manifest.json --pipe --remote \
  2>/dev/null | jq -ce '.parts[] | {objectKey, rows}'
do sleep 1; done
```

```json
{"objectKey":"_jobs/shared_split/0000000000000000/1/RegionID=229/part-0.parquet","rows":235008}
{"objectKey":"_jobs/shared_split/0000000000000000/1/RegionID=2/part-1.parquet","rows":89540}
{"objectKey":"_jobs/shared_split/0000000000000000/1/RegionID=1/part-2.parquet","rows":21015}
```

- The column is in the name and no longer in the file. WCOL does not read it back from the name. To keep it, select it twice: `SELECT RegionID AS region, RegionID, …`, and partition by `region`.
- Each scan writes its own file for each value, so the more scans, the more files. `"maxNodes": 1` above leaves one a value, as `--nodes 1` does for the command. A scan that would write more than 4096 files fails.
- It works best if the rows of one value are close together in the source. If they are scattered over many values, a scan has to close files and start new ones, and you get many small files.
- Partition by whole numbers or text. Floats, dates, times, decimals and UUIDs are refused.
- The query can only pick rows and columns. To partition the result of a `GROUP BY` or `ORDER BY`, write that result first, and partition it with a second job.

In names, letters, digits and `- _ .` stay as they are, and other characters are written as `%20` and the like. `NULL` is `__HIVE_DEFAULT_PARTITION__`.

## What is in a file

- **Row groups.** A row group is a slice of rows that a reader can take on its own. From the command it has up to 122,880 rows, and ends earlier once it holds 16 MiB, or less under a small `--memory`. On Cloudflare it has up to 65,536, and ends earlier if a text column in it reaches 2 MiB. To set the rows yourself, use `--target-row-group-rows`, or `"targetRowGroupRows"` in `output`.
- **Types.** Whole numbers, floats, booleans, text, dates and timestamps keep their types. A whole number that the query computes is a `BIGINT`, `CAST(x AS INTEGER)` too, where DuckDB writes an `INTEGER`. Times of day, decimals, UUIDs and timestamps [in whole seconds](command.md#dates-kept-as-numbers) cannot be written yet. Such a query is refused.
- **Dictionaries.** Where a column's values repeat enough, the command writes each distinct value once and a short number per row, which makes text columns much smaller. It does not with `--partition-by`. Cloudflare does so only for columns that the source file stores that way.
- **Compression.** The command compresses with Snappy. Cloudflare does not compress, so its files are larger than those from other writers.
- **Statistics.** A row group has the lowest and highest value of each column of whole numbers, booleans, dates or timestamps, so a reader can skip the row groups it does not need. Text and floats have none, and neither has a file that Cloudflare joins from several.
