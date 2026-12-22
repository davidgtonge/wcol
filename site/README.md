# wcol.dev site

Static, text-first project site, built from repository docs and the CSVs in `docs/results/`. The headline CI numbers, per-query tables and charts, Wasm sizes (`docs/results/wasm-sizes.csv`), the feature-matrix count (`docs/results/feature-matrix.csv`) and the production line count (`scripts/loc.ts`) are generated at build time. Some prose still quotes numbers by hand: older lab runs (GCP sweeps, Cloudflare, the 1 GiB CI run), with their commit or run named beside them.

```bash
npm run build:site              # HTML only
npm run build:site:full         # includes browser playground (needs Wasm build)
npm run sync:diary              # check for GitHub lab/experiment PRs not yet summarised in docs/diary/experiments/
```

The engineering diary (`/engineering/`) groups concise **design records** (`docs/diary/decisions/*.md`) and **architectural experiments** (`docs/diary/experiments/*.md`) by area—each using the same hypothesis / what was tried & results / decision structure—followed by long-form essays, interactive explainers, and benchmark links.

Local preview:

```bash
npx wrangler pages dev site/dist
```

Benchmark charts under `/results/generated-*.svg` are produced at build time from `docs/results/duckdb-comparisons.csv` and the CI CSVs. The newest `docs/results/ci-full-hits-<commit>.csv` is the headline (runs sort by date, then run id).

To publish a `bench.yml` run: download its `bench-csv-x86-64` and `bench-csv-arm64` artifacts (each holds `ci-full-hits-<commit>.csv`), append the arm64 file's data rows to the x86-64 file, commit the result under `docs/results/`, and rebuild. Older runs without those artifacts can be exported from their `bench-<arch>` JSONL with `site/scripts/export-ci-bench-csv.ts` (see its header for the environment it reads). To refresh Wasm sizes, copy the two `{"artifact",...}` lines CI's `npm run build` step prints into `docs/results/wasm-sizes.csv`. The feature-matrix count is what `cargo test -p wcol --features native,kmeans --test feature_matrix -- --nocapture` prints; CI runs that test, which fails when the set of answered queries changes.

## Publishing

Nothing publishes the site by itself. Two workflows can, each run by hand:

- **GitHub Pages** (`.github/workflows/pages.yml`): `gh workflow run pages.yml --ref main`. It builds the Wasm and the site and publishes them at https://davidgtonge.github.io/wcol/. The same workflow builds a pull request that changes the site, without publishing; its `github-pages` artifact is the site, unpacked with `tar -xf artifact.tar`. The build takes the path the site is served under as `--base=/wcol/`, and the workflow gets it from the repository's Pages settings, so a custom domain needs only a new run.
- **Cloudflare Pages** (`.github/workflows/wcol-dev.yml`): needs a Pages project named `wcol` and the `CLOUDFLARE_API_TOKEN` / `CLOUDFLARE_ACCOUNT_ID` secrets. Cloudflare Pages refuses files over 25 MiB, so there the playground's sample comes from GitHub.

`docs/article.md` and markdown under `docs/explainers/` are drafts and are never copied to the site.
