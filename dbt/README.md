# dbt-wcol

A [dbt](https://docs.getdbt.com/) adapter for WCOL. It runs `table` models on your [Cloudflare deployment](../docs/deploy.md), writes each as Parquet to your bucket, and runs dbt's tests on them.

This is a first version. It has run against a local WCOL only, never against Cloudflare, and it is not on PyPI. It is for models that read **one table at a time**: WCOL cannot write the result of a join as Parquet.

## Install

```sh
pip install ./dbt dbt-core
```

## Profile

The adapter needs two ways in. It sends queries to the coordinator, and it reads and writes the bucket through [R2's S3 API](https://developers.cloudflare.com/r2/api/s3/api/), because the job API does not list the files that a job wrote. Make an [R2 token](https://developers.cloudflare.com/r2/api/tokens/) that may read and write objects in the bucket.

```yaml
shop:
  target: wcol
  outputs:
    wcol:
      type: wcol
      url: https://wcol-coordinator.YOUR-SUBDOMAIN.workers.dev
      token: "{{ env_var('WCOL_API_TOKEN') }}"
      bucket: my-bucket
      s3_endpoint_url: https://ACCOUNT-ID.r2.cloudflarestorage.com
      s3_access_key_id: "{{ env_var('R2_ACCESS_KEY_ID') }}"
      s3_secret_access_key: "{{ env_var('R2_SECRET_ACCESS_KEY') }}"
      schema: analytics
      threads: 4
```

| Setting | Meaning |
|---|---|
| `bucket` | The bucket that WCOL is deployed with, by its own name. A job calls it `output` |
| `prefix` | Where the adapter keeps its tables, `dbt` unless set |
| `iceberg_catalog` | The [catalog](../docs/deploy.md#iceberg-catalogs) of Iceberg sources that name none |
| `job_timeout_seconds` | How long to wait for one job, 900 unless set. The job itself is not stopped |

## Sources

WCOL has no tables of its own, so each source says where its files are, under `meta.wcol`:

```yaml
sources:
  - name: raw
    tables:
      - name: orders
        config:
          meta:
            wcol: { key: raw/orders.parquet }
      - name: hits
        config:
          meta:
            wcol: { keys: [raw/hits-1.parquet, raw/hits-2.parquet], types: { EventDate: DATE } }
      - name: events
        config:
          meta:
            wcol:
              iceberg: { catalog: main, namespace: sales, table: events }
```

`key`, `keys`, `bucket` and `types` mean what they do [in a job](../docs/job-api.md#request). In `iceberg`, the namespace is the source's name and the table is the table's name, unless set.

## Models

Set `+materialized: table` in `dbt_project.yml`. dbt's default is `view`, which WCOL cannot keep. `ephemeral` models work too.

A model can do what [a Parquet export](../docs/transform.md) can: filter, compute, `GROUP BY`, `ORDER BY`, window functions and `UNION ALL`. It reads `ref()` and `source()`: a table's name written out is not found.

Each table's name in a query is its schema and name, as one word: `"analytics.orders"`. So give a table an alias to name its columns by it, as in `from {{ ref('orders') }} as orders`.

## How a table is kept

```text
dbt/catalog/analytics/orders.json          the files that are analytics.orders now
dbt/tables/analytics/orders/<job id>/      one build: the _manifest.json of its export
_jobs/<job id>/…                           the build's Parquet files
```

A build is a job that writes to a new prefix. When the job has completed, the adapter reads its manifest and writes the catalog entry, in one write. That write is the replacement: a query reads either the old files or the new ones, never some of each. If a build fails, the entry stays as it was.

What follows from this:

- **Keep `_jobs/`.** Your tables' files are there. Do not set the [lifecycle rule](../docs/deploy.md) that deletes old files under it.
- **Old builds stay.** Nothing deletes the files of a replaced or dropped table, as a query may still be reading them. They take space until you delete them yourself.
- **Two runs at once** that build one table each complete, and the one that writes its entry last wins.
- **Each build is by itself.** A `dbt run` that fails half way leaves some tables new and some old.
- Schema and table names have only letters, digits, `_` and `-`.

## Tests

| Test | |
|---|---|
| `not_null`, `unique` | Run |
| `accepted_values` | Runs. For a column of numbers or booleans, set `quote: false`: WCOL does not compare a number with a text |
| `relationships` | Runs, for keys of integers, text or dates. WCOL refuses to join floats, or a number with a text |
| Your own, singular or generic | Run if [WCOL runs their SQL](../docs/sql.md) |

A test's answer is JSON, so it may join. It may not select a comparison as a column: write `CASE WHEN`. `dbt show` works too.

## Not supported

Each of these fails with its reason:

- `view`, `materialized_view` and `incremental` models, snapshots, seeds and `dbt clone`.
- A model that joins.
- Writing a model as an Iceberg table. WCOL only reads them.
- Unit tests, `store_failures`, source freshness and functions.
- `pre_hook`, `post_hook`, `grants`, `sql_header`, `persist_docs`, `partition_by` and enforced contracts.
- `dbt docs generate` without `--empty-catalog`.

Python models are not supported either.

## Also worth knowing

- A query's answer has no column types. The adapter reads them from the values, so a date, a time or a whole number past 2⁵³ counts as text, and a boolean as a number.
- The answer of a test or of `dbt show` is JSON, which can be [1 MiB](../docs/job-api.md#limits).
- A job request can be 256 KiB, which limits how many files a query can read, to some thousands.
- In compiled SQL, each table's name follows a comment, `/*wcol*/`, which tells the adapter what the table is. WCOL ignores it.

## Develop

From the repository, with its `node_modules` and [built Wasm](../README.md):

```sh
python3 -m venv dbt/.venv
dbt/.venv/bin/pip install -e 'dbt[test]'
dbt/.venv/bin/pytest dbt/tests
```

`tests/unit` needs neither. `tests/e2e` runs `dbt build` and `dbt test` on a small project, against the real coordinator and nodes in one process (`tests/e2e/coordinator.ts`). The Worker's front, R2 and its S3 API, and the Iceberg catalog are stand-ins there, so nothing checks the S3 signatures or R2's behaviour.
