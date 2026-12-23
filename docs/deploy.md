# Deploy to Cloudflare

`npm run deploy` (`scripts/deploy-worker.ts`) deploys both Workers from this checkout: the node Worker (`cloudflare/wrangler.node.toml`: scan and reducer Durable Objects, and the reducer container app), then the coordinator Worker (`cloudflare/wrangler.toml`), which binds the node Worker's classes. It then waits until the coordinator's `GET /version` reports the new deploy.

## You need

- A Cloudflare account with Workers Paid (Durable Objects with SQLite storage, and Containers), and an R2 bucket.
- Docker, running, with the buildx plugin: `docker buildx version` must work. Docker cross-compiles the native reducer, and wrangler builds the container image with BuildKit (`docker build --load`), which the legacy builder refuses. Docker Desktop includes buildx. With Homebrew's `docker` CLI (under colima, say), `brew install docker-buildx` and add the `cliPluginsExtraDirs` entry its caveat prints to `~/.docker/config.json`.
- Node and Rust as in [Build and test](../README.md#build-and-test), and `npx wrangler login` (or `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`).

## Steps

1. Set `bucket_name` under `[[r2_buckets]]` in both wrangler files, and upload your Parquet file to that bucket.
2. `npm run build:wasm`, after every Rust change the Workers run. Deploy bundles the Workers itself but takes the Wasm as built: it does not rebuild it.
3. `npm run deploy`. Before it uploads anything it checks for buildx and runs `npm run build:reducer` (`cloudflare/reducer/build.sh`), which cross-compiles `rust/wcol-reducer-server` for linux/amd64 in Docker into `cloudflare/reducer/bin/wcol-reducer-server`: about 90 s the first time, 15 s after. Like every native x86-64 Linux build it targets x86-64-v3 (AVX2; `rust/.cargo/config.toml`), though Cloudflare's docs promise only `linux/amd64`, not the CPU's features. Wrangler then builds the image from `cloudflare/reducer/Dockerfile`, pushes it, and the node Worker's reducer containers run it. If either step fails, deploy stops there, says why, and has deployed nothing.
4. `npx wrangler secret put WCOL_API_TOKEN --config cloudflare/wrangler.toml`, once. `/jobs` requires `Authorization: Bearer <token>` and refuses every job until the secret is set: one request can start hundreds of Durable Objects and containers on your account. Deploy warns while it is unset.

### Iceberg catalogs

To let jobs read [Iceberg tables](job-api.md#iceberg-tables) from R2 Data Catalog, or another REST catalog whose tables are in R2:

1. Bind each bucket the tables lie in, in **both** wrangler files, under a name that starts with `R2_`:

   ```toml
   [[r2_buckets]]
   binding = "R2_LAKE"
   bucket_name = "my-lake"
   ```

2. Name the catalog in `cloudflare/wrangler.toml`. `buckets` maps each bucket to its binding, lower case and without the prefix; a table with a file in any other bucket is refused.

   ```toml
   WCOL_ICEBERG_CATALOGS = '{ "main": { "uri": "https://catalog.cloudflarestorage.com/<account>/my-lake", "warehouse": "<account>_my-lake", "buckets": { "my-lake": "lake" } } }'
   ```

3. `npx wrangler secret put WCOL_ICEBERG_TOKEN_MAIN --config cloudflare/wrangler.toml`: a token that may read the catalog. Only the coordinator holds it, and files are read through the bindings.
4. Build with `npm run build:wasm:zstd`: Iceberg writers compress with ZSTD unless told otherwise, and the default build does not read it. It needs a clang with the WebAssembly backend (`scripts/build-split-wasm.mjs`).

To check the wrangler files without deploying, once `npm run build:workers` has written `cloudflare/dist` and `npm run build:reducer` the reducer binary (the dry run builds the image locally, without pushing it):

```bash
cd cloudflare && npx wrangler deploy --dry-run --config wrangler.node.toml && npx wrangler deploy --dry-run --config wrangler.toml
```

## Limits

The reducer container app uses the `durable_object` scheduling policy: nothing is provisioned until a reducer object starts its container, and the object destroys it once its output is read. Wrangler accepts no `max_instances` or `instance_type` for such an app, so the app has no instance cap of its own. What bounds containers:

- `WCOL_MAX_REDUCERS` (`wrangler.toml`, 128): no job asks for more reducers, so no job starts more containers.
- `WCOL_MAX_CONTAINER_INSTANCE` (`standard-3`): the largest instance a job may ask for. As with every limit here, a value WCOL cannot read fails each job with a `500` that names the setting, rather than falling back to the default.
- The account's Containers limits, for jobs that run at once.
- `WCOL_API_TOKEN`: without it nobody can start a job.

Containers and Durable Objects run only while a job does; nothing is kept warm between jobs.
