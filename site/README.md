# The website

Five pages, published at https://davidgtonge.github.io/wcol/. Their text is in `pages.ts`. The numbers against DuckDB come from the newest `docs/results/ci-full-hits-<commit>.csv`; the older 1 GiB and ClickHouse results are written into the text, each with a link to its source. The playground is the browser demo in `src/browser`.

## Build

```bash
npm ci
npm run build:wasm && npm run build:browser
npm run build:site        # writes site/dist, to serve at /
```

`npm run build:site -- --base=/wcol/` builds it to serve under `/wcol/`. A pull request that changes the site builds it too, and keeps it as the `github-pages` artifact of its Pages run.

## Update the numbers

```bash
npx tsx site/bench-csv.ts <run id>        # a bench.yml run on main, with 12 GiB
```

This writes a new CSV, which the next build uses.

## Publish

```bash
gh workflow run pages.yml --ref main
```

Nothing else publishes the site: merging to main does not.
