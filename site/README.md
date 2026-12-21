# wcol.dev site

Static, text-first project site. Built from repository docs and `docs/results/` CSV artifacts — no hand-maintained benchmark numbers.

```bash
npm run build:site              # HTML only
npm run build:site:full         # includes browser playground (needs Wasm build)
npm run sync:diary              # check for GitHub lab/experiment PRs not yet summarised in docs/diary/experiments/
npm run deploy:site             # build + wrangler pages deploy
```

The engineering diary (`/engineering/`) groups concise **design records** (`docs/diary/decisions/*.md`) and **architectural experiments** (`docs/diary/experiments/*.md`) by area—each using the same hypothesis / what was tried & results / decision structure—followed by long-form essays, interactive explainers, and benchmark links.

Local preview:

```bash
npx wrangler pages dev site/dist
```

Benchmark charts under `/results/generated-*.svg` are produced at build time from `docs/results/duckdb-comparisons.csv` and CI CSVs. After a `bench.yml` run, copy new `results-*.jsonl` rows into `docs/results/ci-full-hits-<commit>.csv` (same process as today) and rebuild.