# The website

Six pages, published at https://wcol.dev/. Their text is in `pages.ts`. The numbers against DuckDB come from the newest `docs/results/ci-full-hits-<commit>.csv`; the older 1 GiB and ClickHouse results are written into the text, each with a link to its source. The Scaling page is `scaling.ts`, with its charts and text, and reads `docs/results/scaling-grid.csv`. The playground is the browser demo in `src/browser`.

Every page is light or dark, as the system is set or as the visitor picks with the toggle (`theme.js`). `src/browser/theme.css` names each colour once, for both; the other styles use its names.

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

The Scaling page's numbers come from the resource matrix's runner, which needs a quiet Linux machine and is on the branch `bench-matrix` ([#75](https://github.com/davidgtonge/wcol/pull/75), `docs/matrix.md` there). Run every configuration and engine in one stretch, in a drawn order (`--seed`): the disk's speed differs from day to day, and numbers from two days do not compare. Then write the CSV from the runner's records, the oldest file first:

```bash
npx tsx site/scaling-csv.ts <records.jsonl>...
```

Where two files measured an engine with the same threads and memory, the later one counts. The Scaling and home pages work out their numbers and dates from the CSV, but not what their sentences claim: read them again after an update.

## Publish

```bash
gh workflow run pages.yml --ref main
```

Nothing else publishes the site: merging to main does not.
