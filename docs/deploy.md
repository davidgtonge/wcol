# Deploy to Cloudflare

WCOL can run on your own Cloudflare account. A query then spreads over many small servers that Cloudflare starts on demand, and reads Parquet files from R2, Cloudflare's file storage. Between queries only containers wait, for [as long as you set](#settings).

This is the newest part of WCOL, and still experimental. There is no hosted service to sign up for.

## What you need

- A Cloudflare account on the [Workers Paid plan](https://developers.cloudflare.com/workers/platform/pricing/), with R2 switched on. The free plan has no containers.
- [Node](https://nodejs.org) 22.18 or newer and [Rust](https://rustup.rs).
- `wasm-opt` and `wasm-metadce`, from the package `binaryen`.
- `clang` and `llvm-ar`, from the packages `clang` and `llvm`, or on a Mac from Homebrew's `llvm`. WCOL compiles its ZSTD reader with them.
- [Docker](https://docs.docker.com/get-started/get-docker/), running. `docker buildx version` has to print a version. Docker Desktop has this. With Homebrew's `docker`, run `brew install docker-buildx` and follow what it prints.

## 1. Get the code

```sh
git clone https://github.com/davidgtonge/wcol.git
cd wcol
npm ci
(cd rust && rustup target add wasm32-unknown-unknown && cargo fetch)
npx wrangler login
```

`wrangler` is Cloudflare's own command, and `npm ci` installs it here. The last line opens your browser, to sign in.

## 2. Make a bucket and put a file in it

Pick a name and [a region](https://developers.cloudflare.com/r2/reference/data-location/) near you: `weur` and `eeur` are Western and Eastern Europe, `wnam` and `enam` Western and Eastern North America, `apac` is Asia and the Pacific, and `oc` is Oceania.

```sh
npx wrangler r2 bucket create my-bucket --location weur
npx wrangler r2 object put my-bucket/hits.parquet --file data/hits_subset_500k.parquet --remote
```

Do not leave out `--remote`. Without it, `wrangler` writes to a folder on your own machine. It uploads files of up to 300 MiB. For larger ones, use [another way to upload](https://developers.cloudflare.com/r2/objects/upload-objects/).

Then open `cloudflare/wrangler.toml` and `cloudflare/wrangler.node.toml`, and change these two lines in both:

```toml
bucket_name = "my-bucket"
WCOL_DO_LOCATION_HINT = "weur"
```

The second one starts the servers in the region of the bucket. Far from it, every read is slower.

## 3. Deploy

WCOL is two Workers, and each one refers to the other. On an account that has neither, Cloudflare may refuse the first because the second is not there yet. So for the first deploy only, put a `#` before these four lines of `cloudflare/wrangler.node.toml`:

```toml
[[durable_objects.bindings]]
name = "WCOL_COORDINATOR"
class_name = "WcolCoordinator"
script_name = "wcol-coordinator"
```

Build and deploy:

```sh
npm run build:wasm
npm run deploy
```

This builds a container image too, so the first time takes a few minutes. Then remove the four `#`, and run `npm run deploy` once more.

At the end it prints the address of your WCOL, such as `https://wcol-coordinator.YOUR-SUBDOMAIN.workers.dev`. If there is no address, your account has no [workers.dev subdomain](https://developers.cloudflare.com/workers/configuration/routing/workers-dev/) yet. Set one in Cloudflare's dashboard and deploy again.

## 4. Set a token

Until you set a token, WCOL refuses every query. One query can start hundreds of servers on your account, so nobody else should be able to send one. Make up a long token, and paste it when `wrangler` asks:

```sh
openssl rand -hex 32
npx wrangler secret put WCOL_API_TOKEN --config cloudflare/wrangler.toml
```

## 5. Send a query

Set the address and your token:

```sh
export WCOL_URL=https://wcol-coordinator.YOUR-SUBDOMAIN.workers.dev
export WCOL_API_TOKEN=YOUR-TOKEN
```

Then count the views and users in the file. [jq](https://jqlang.org) picks the answer out of what comes back:

```sh
curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '{
  "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
  "sql": "SELECT COUNT(*) AS views, COUNT(DISTINCT UserID) AS users FROM hits",
  "output": { "format": "json" }
}' | jq -c '{columns, rows}'
```

```json
{"columns":["views","users"],"rows":[[500000,34565]]}
```

In the request, `"bucket": "output"` always stands for the bucket you set in step 2, whatever its name.

You can also open the address in a browser. That is the console: enter the token, send a query, and watch its tasks run.

Next: [the Cloudflare API](job-api.md), and [writing Parquet](transform.md).

## What it creates

| On your account | What it does |
|---|---|
| The Worker `wcol-coordinator` | Answers requests, plans each query and puts its answer together. One Durable Object does this for queries that come one after another |
| The Worker `wcol-node` | Reads files and groups rows, in Durable Objects that each job starts |
| The container app `wcol-reducer`, and its image | Groups rows for queries with more than a few groups |
| `_jobs/` and `_models/` in your bucket | The records and results of jobs, and trained models |

## What it costs

WCOL is free, and Cloudflare bills you for what it uses. These are the kinds of use, with Cloudflare's prices:

- [Workers](https://developers.cloudflare.com/workers/platform/pricing/): the monthly plan, requests and CPU time, and the logs and traces, which are on for every request.
- [Durable Objects](https://developers.cloudflare.com/durable-objects/platform/pricing/): requests, the time they run, and a little storage for each job.
- [R2](https://developers.cloudflare.com/r2/pricing/): the files you keep, and each read and write. A query reads a file in many parts, and each part is a read.
- [Containers](https://developers.cloudflare.com/containers/pricing/): memory, CPU and disk while a query uses them, and memory and disk while they wait for the next one.

<a id="after-a-query"></a>

Queries that come one after another share one coordinator, the Durable Objects that read their files, and the containers that group their rows. If a query used containers, they wait 5 minutes for another one, which then does not wait for containers to start. Each query restarts the 5 minutes, and a waiting container costs its memory and disk. `WCOL_CONTAINER_IDLE_SECONDS` sets the time. A query that comes while another runs has Durable Objects and containers of its own, which stop with it. So has a query that is tried again.

Once the containers have stopped and no query runs, only storage and the plan cost anything. The records in `_jobs/` stay until you delete them. This rule deletes them after 30 days:

```sh
npx wrangler r2 bucket lifecycle add my-bucket old-jobs _jobs/ --expire-days 30
```

Parquet files that jobs have written are under `_jobs/` as well, so it deletes those too.

## Settings

These are at the end of `cloudflare/wrangler.toml`, unless the table says otherwise. Deploy again after a change.

| Setting | Here | Meaning |
|---|---|---|
| `WCOL_DO_LOCATION_HINT` | `eeur` | The region where the servers start. Set it in `wrangler.node.toml` too |
| `WCOL_URL_SOURCE_HOSTS` | empty | The hosts a query may read files from, with commas between them. While it is empty, queries read only from R2 |
| `WCOL_MAX_NODES` | `32` | The most scans of one query |
| `WCOL_MAX_REDUCERS` | `128` | The most reducers of one query, and so the most containers it can start |
| `WCOL_MAX_CONTAINER_INSTANCE` | `standard-3` | The largest container a query may ask for |
| `WCOL_CONTAINER_IDLE_SECONDS` | `300` | How long containers wait for another query after one has used them. `0` stops them with their query. It is in `wrangler.node.toml` |
| `WCOL_JOB_SYNC_MS` | not set: `10000` | How long a request waits for its answer before it returns `202` |
| `WCOL_JSON_MAX_BYTES` | not set: `1048576` | The largest JSON answer |
| `WCOL_FAULT_INJECTION` | not set | Leave it unset. Set to `1` on a test deployment, it lets a request make one of its own tasks fail once (`failFirstAttemptTaskId`), to test retries |

A value that WCOL cannot read makes every query fail with a message that names the setting.

## Iceberg catalogs

Jobs can read [Iceberg tables](job-api.md#iceberg-tables), and [append to them](job-api.md#append-to-a-table), from R2 Data Catalog, or from another REST catalog whose tables are in R2. To set one up:

1. Add the bucket of the tables to both `wrangler` files. Its `binding` starts with `R2_`:

   ```toml
   [[r2_buckets]]
   binding = "R2_LAKE"
   bucket_name = "my-lake"
   ```

2. Name the catalog at the end of `cloudflare/wrangler.toml`, here `main`. `buckets` lists each bucket with its binding, in lower case and without `R2_`:

   ```toml
   WCOL_ICEBERG_CATALOGS = '{ "main": { "uri": "https://catalog.cloudflarestorage.com/ACCOUNT-ID/my-lake", "warehouse": "ACCOUNT-ID_my-lake", "buckets": { "my-lake": "lake" } } }'
   ```

3. Paste a token that may read the catalog, and write to it if jobs append to tables. The secret's name ends in the catalog's:

   ```sh
   npx wrangler secret put WCOL_ICEBERG_TOKEN_MAIN --config cloudflare/wrangler.toml
   ```

4. Build with Iceberg, which the default build leaves out, and deploy:

   ```sh
   npm run build:wasm:iceberg
   npm run deploy
   ```

A job can also read plain files from such a bucket, as `"bucket": "lake"`. WCOL writes only to `output`, and to the folders of a table that a job appends to.

## Get a newer version

```sh
git pull
npm ci
npm run build:wasm
npm run deploy
```

If you read Iceberg tables, build with `npm run build:wasm:iceberg` here too.

Your changes to the two `wrangler` files stay, unless the new version changes the same lines. Git tells you if so.

## Remove it

Delete the two Workers. This deletes their Durable Objects, and with them the state of every job:

```sh
npx wrangler delete --force --config cloudflare/wrangler.toml
npx wrangler delete --force --config cloudflare/wrangler.node.toml
```

`--force` is there because each Worker refers to the other. Then find the container app and its image, and delete both by the names that the lists print:

```sh
npx wrangler containers list
npx wrangler containers delete CONTAINER-ID
npx wrangler containers images list
npx wrangler containers images delete IMAGE:TAG
```

Your files are still in the bucket. To delete it, empty it first in Cloudflare's dashboard:

```sh
npx wrangler r2 bucket delete my-bucket
```
