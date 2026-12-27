# dbt-wcol

A [dbt](https://docs.getdbt.com/) adapter for WCOL. It builds `table` models from Parquet and CSV files, keeps each as Parquet files in a folder, and runs dbt's tests on them. WCOL runs inside dbt, on your laptop or a server: there is no service to start, and nothing to sign in to.

It can also build them [on your Cloudflare deployment](#on-cloudflare).

This is a first version. It is not on PyPI, nor is the `wcol` package that it runs, so you build both from the repository.

## Install

You need Python 3.10 or newer, [Rust](https://rustup.rs) and Node.js:

```sh
git clone https://github.com/davidgtonge/wcol
cd wcol
python3 -m venv .venv
. .venv/bin/activate
pip install maturin dbt-core ./dbt
npm run build:python
```

## Build a model

With that environment active, make a project of one CSV file and one model:

```sh
mkdir -p shop/data shop/models
cd shop
printf 'id,day,amount\n1,2026-01-01,20\n2,2026-01-01,5\n3,2026-01-02,7\n' > data/orders.csv
cat > dbt_project.yml <<'END'
name: shop
profile: shop
models:
  +materialized: table
END
cat > profiles.yml <<'END'
shop:
  target: local
  outputs:
    local: { type: wcol, path: data, schema: analytics, threads: 4 }
END
cat > models/sources.yml <<'END'
sources:
  - name: raw
    tables:
      - name: orders
        config: { meta: { wcol: { key: orders.csv } } }
END
echo "select day, sum(amount) as total from {{ source('raw', 'orders') }} group by day" > models/days.sql
dbt build
dbt show --inline "select * from {{ ref('days') }}"
```

The table is now a Parquet file under `data/dbt/tables/analytics/days/`.

## Profile

| Setting | Meaning |
|---|---|
| `path` | The folder that holds your files, and that tables are kept in. It must be there. If it is relative, it is so to the project's folder, the one with `dbt_project.yml` |
| `sources_in_s3` | `true` lets [a source be in S3](#sources-in-s3). It is off unless set |
| `schema` | The folder of a model's table, unless the model sets another |
| `threads` | How many models dbt works on at once |
| `prefix` | The folder in `path` where the adapter keeps its tables, `dbt` unless set |

The adapter writes and deletes only in `<path>/dbt/`. It only ever reads your sources.

However many `threads` there are, WCOL runs at most two queries at once. Each uses every core and up to a quarter of the memory that dbt may use. Past that, a query writes to temporary files.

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
```

A `key` is a file's path in the profile's `path`, or an absolute one. It can be [in S3](#sources-in-s3) if the profile allows that, but not at a URL: copy those files to this machine first. `keys` are Parquet files with the same columns, each named: `*` does not work. `types` names integer columns that hold days (`DATE`) or seconds (`TIMESTAMP_S`) since 1970, or columns of a CSV file to read as text (`VARCHAR`).

### Sources in S3

With `sources_in_s3: true` in the profile, beside `path`, a key can be the name of a Parquet file in S3:

```yaml
wcol: { key: s3://my-bucket/raw/orders.parquet }
```

It needs AWS credentials where the AWS tools have them, such as `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` or your AWS profile: [the whole list](../docs/command.md#files-in-s3-and-at-urls). None go in dbt's profile. S3 charges for requests, and each query of a source, a test's too, makes at least one for each file. A source that many models read is cheaper as a model of its own, which they then read from this machine.

It is a setting because a dbt package can declare sources too, and dbt would read them with your credentials. Models and seeds stay in `path`: WCOL does not write to S3. CSV files and `*` do not work there.

## Models

Set `+materialized: table` in `dbt_project.yml`. dbt's default is `view`, which WCOL cannot keep. `ephemeral` models work too.

A model can filter, compute, join, `GROUP BY`, `ORDER BY`, use window functions and `UNION ALL`: [the SQL reference](../docs/sql.md) has the rest. In a join, name the columns: WCOL refuses `SELECT *` there. It reads `ref()` and `source()`: a table's name written out is not found.

Each table's name in a query is its schema and name, as one word: `"analytics.orders"`. So give a table an alias to name its columns by it, as in `from {{ ref('orders') }} as orders`.

## Seeds

`dbt seed` and `dbt build` make each CSV file in `seeds/` a table, on this machine only. WCOL reads the file as it does [any CSV file](../docs/csv.md), so WCOL tells the types and the delimiter, not dbt: `007` makes a column text. In `column_types`, a column can be `varchar`, or what WCOL can [cast](../docs/sql.md) its values to, such as `double`.

The first row must be the columns' names. If WCOL would take it for a row, as one of years above numbers, the seed fails.

## How a table is kept

```text
data/dbt/catalog/analytics/orders.json       the files that are analytics.orders now
data/dbt/tables/analytics/orders/<build>/    one build's Parquet files
```

A build writes its files to a new folder. When they are all there, the adapter replaces the catalog entry in one step. So a query reads either the old table or the new one, never some of each, and if a build fails, the table stays as it was.

**To read a table from elsewhere, read the files that its entry names.** Do not use a glob such as `orders/*/*.parquet`: the build before is still there, and you would count its rows too. In Python:

```python
import json, pathlib, polars, wcol

data = pathlib.Path("data")
files = [data / name for name in json.loads((data / "dbt/catalog/analytics/days.json").read_text())["files"]]

polars.read_parquet(files)
wcol.query({"days": files}, "SELECT * FROM days")
```

What follows from this:

- **One old build stays,** as a query may still be reading it. The next build of the table deletes it. So a table takes the space of two builds.
- **A dropped table's files go at once,** and a query that is still reading them may fail.
- **The folder can be moved or copied.** Its entries name files by their paths in it.
- **Two runs at once** that build one table each complete, and the one that writes its entry last wins. The other's files may stay in `dbt/tables/`, as may those of a run that was killed. Nothing reads them, and nothing deletes them. The two also share no limit of memory.
- **Each build is by itself.** A `dbt run` that fails half way leaves some tables new and some old.
- **Ctrl-C** starts no more queries, and waits for those that run. Press it again to end without waiting.
- **After a power cut** the newest tables may be damaged, as the adapter does not wait for the disk to have their files. Build them again.
- Schema and table names have only letters, digits, `_` and `-`. Two that differ only in case are refused where the first has files, as they are one file on a Mac or Windows.

## Tests

| Test | |
|---|---|
| `not_null`, `unique` | Run |
| `accepted_values` | Runs. For a column of numbers or booleans, set `quote: false`: WCOL does not compare a number with a text |
| `relationships` | Runs, for keys of integers, text or dates. WCOL refuses to join floats, or a number with a text |
| Your own, singular or generic | Run if [WCOL runs their SQL](../docs/sql.md) |

A test may not select a comparison as a column: write `CASE WHEN`. `dbt show` works too.

## Not supported

Each of these fails with its reason:

- `view`, `materialized_view` and `incremental` models, snapshots and `dbt clone`.
- Seeds [on Cloudflare](#on-cloudflare).
- Writing a model as an Iceberg table, and reading one with a `path`.
- Unit tests, `store_failures`, source freshness and functions.
- `pre_hook`, `post_hook`, `grants`, `sql_header`, `persist_docs`, `partition_by` and enforced contracts.
- `dbt docs generate` without `--empty-catalog`.

Python models are not supported either.

## On Cloudflare

The same project runs on your [Cloudflare deployment](../docs/deploy.md), with a target of its own. Models are built by [jobs](../docs/job-api.md), and tables are kept in your bucket. It has built one small project there, on 23 December 2026, but for its Iceberg model. It needs WCOL newer than 0.2.0 for models that join, and not the `wcol` Python package.

The adapter needs two ways in. It sends queries to the coordinator, and it reads and writes the bucket through [R2's S3 API](https://developers.cloudflare.com/r2/api/s3/api/), because the job API does not list the files that a job wrote. Make an [R2 token](https://developers.cloudflare.com/r2/api/tokens/) that may read and write objects in the bucket.

```yaml
shop:
  target: cloudflare
  outputs:
    cloudflare:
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

What differs there:

- A source's `key`, `keys`, `bucket` and `types` mean what they do [in a job](../docs/job-api.md#request).
- A source can be an Iceberg table, if WCOL was [built with it](../docs/deploy.md#iceberg-catalogs): `wcol: { iceberg: { catalog: main, namespace: sales, table: events } }`. The namespace is the source's name and the table is the table's name, unless set.
- A job writes its files under `_jobs/`, and the adapter has the bucket copy them to the table's new folder, then deletes them there. What else a job leaves under `_jobs/`, its records and the tables between its steps, stays. No table's files are there, so the [lifecycle rule](../docs/deploy.md) that deletes old files under it is safe. Do not set one for `dbt/`.
- The answer of a test or of `dbt show` is JSON, which can be [1 MiB](../docs/job-api.md#limits). It has no column types. The adapter reads them from the values, so a date, a time or a whole number past 2⁵³ counts as text, and a boolean as a number.
- A job request can be 256 KiB, which limits how many files a query can read, to some thousands.

## Also worth knowing

In compiled SQL, each table's name follows a comment, `/*wcol*/`, which tells the adapter what the table is. WCOL ignores it.

## Develop

From the repository:

```sh
python3 -m venv dbt/.venv
. dbt/.venv/bin/activate
pip install maturin -e 'dbt[test]'
npm run build:python
pytest dbt/tests
```

`tests/unit` tests the parts. `tests/e2e/test_project.py` runs `dbt build` and `dbt test` on a small project, and holds both targets to the same answers:

- **On this machine**, if the `wcol` package is there.
- **On Cloudflare**, if the repository's `node_modules` and [built Wasm](../README.md) are there: the real coordinator and nodes in one process (`tests/e2e/coordinator.ts`). The Worker's front, R2 and its S3 API, and the Iceberg catalog are stand-ins, so these tests check neither the S3 signatures nor R2's behaviour. The model of an Iceberg source is tested if the Wasm was built with `npm run build:wasm:iceberg`.

`tests/e2e/test_hits.py` builds a chain of models over half a million rows on this machine, and tests a run that is killed and two at once.
