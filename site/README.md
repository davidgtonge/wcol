# The website

Published at https://wcol.dev/. The text of the home page is in `home.ts`, of How it works in `pages.ts`, and of Benchmarks in `benchmarks.ts`, with its charts in `charts.ts`. The numbers come from `docs/results` (`results.ts`): against DuckDB from the newest `ci-full-hits-<commit>.csv`, with other amounts of memory and cores from `scaling-grid.csv`, in ClickBench's published results from `clickbench-published.csv`, of 21 engines in 96 MB from `engines-in-96mb.csv`, and on Cloudflare against Athena from `cloudflare-vs-athena-efed947.csv`. The older 1 GiB and ClickHouse results are written into the text, each with a link to its source. The playground is the browser demo in `src/browser`.

The Docs pages are Markdown files in `docs/`, which `docs.ts` draws with [marked](https://marked.js.org) and lists in their order; GitHub shows the same files. What each host runs is in `features.ts`. The Security page is in `security.ts`, and its dependencies come from `Cargo.lock`. Where a query or a command has its answer under it, the answer is what it printed. `tests/docs-examples.test.ts` runs them all, and `npx tsx scripts/docs-examples.ts` writes the answers anew. The other commands are not run: read them again when an install or a deploy changes.

A sample whose query the browser can answer gets a Run button. `samples.ts` finds the query and its options as the site is built, from the Markdown as it stands: an `sql` block, a `wcol` command, or a request to the Cloudflare API, over the sample file. An option that the browser lacks leaves the sample without the button. `run.ts` is the page's script. All samples of a page share one engine, which loads when a reader first reaches for Run. `tests/site-samples.test.ts` runs each of these queries through the browser's own code, and compares the answer with the one that the page prints.

The walkthroughs, under How it works, are in `walkthroughs/`, a file for each page. What they show is real: `record.ts` plans and runs queries over the sample with the engine's Wasm as the site is built, and `parquet-bytes.ts` names the bytes of a small Parquet file that WCOL wrote. Only the run on threads is not made then, as the Wasm has no threads: it is in `threads-run.ts`, which says how it was recorded. Record it anew when the scheduler changes. A walkthrough shows one part at a time, picked by radio buttons (`parts.ts`), which work without scripts. The numbers follow the engine, but the sentences do not: read them again when a plan or a host changes. The page on Snappy (`snappy.ts`) cuts its code from `rust/wcol-snappy`, and its tables from `docs/results/snappy-libraries.csv`, which `scripts/snappy-bench` measured: read it again, and measure again, when that crate changes.

Every page is light or dark, as the system is set or as the visitor picks with the toggle (`theme.js`). `src/browser/theme.css` names each colour once, for both; the other styles use its names.

A shared link shows `preview.png`, 1200 by 627 pixels, which is `preview.html` as Chrome draws it. Its numbers are of the scaling grid, and `tests/site.test.ts` checks them. After a change, draw it again, on a Mac for its fonts:

```bash
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless --allow-file-access-from-files --hide-scrollbars --force-device-scale-factor=1 --window-size=1200,627 --screenshot="$PWD/site/preview.png" "file://$PWD/site/preview.html"
```

LinkedIn keeps what it first saw of a link for about a week. Its [Post Inspector](https://www.linkedin.com/post-inspector/) makes it look again.

## Build

```bash
npm ci
npm run build:coordinator-wasm && npm run build:browser
npm run build:site        # writes site/dist, to serve at /
```

`npm run build:site -- --base=/wcol/` builds it to serve under `/wcol/`. A pull request that changes the site builds it too, and keeps it as the `github-pages` artifact of its Pages run.

## Update the numbers

```bash
npx tsx site/bench-csv.ts <run id>        # a bench.yml run on main, with 12 GiB
```

This writes a new CSV, which the next build uses.

```bash
npx tsx site/clickbench-csv.ts <commit>   # of ClickHouse/ClickBench
```

This works out how WCOL compares in ClickBench's published results at that commit, by ClickBench's scoring.

The numbers for one machine come from the resource matrix's runner, which needs a quiet Linux machine and is on the branch `bench-matrix` ([#75](https://github.com/davidgtonge/wcol/pull/75), `docs/matrix.md` there). Run every configuration and engine in one stretch, in a drawn order (`--seed`): the disk's speed differs from day to day, and numbers from two days do not compare. Then write the CSV from the runner's records, the oldest file first:

```bash
npx tsx site/scaling-csv.ts <records.jsonl>...
```

Where two files measured an engine with the same threads and memory, the later one counts. The Benchmarks and home pages work out their numbers and dates from the CSV, but not what their sentences claim: read them again after an update.

## Publish

```bash
gh workflow run pages.yml --ref main
```

Nothing else publishes the site: merging to main does not. `RELEASE` in `pages.ts` is the release that the footer names, and `docs/changelog.md` has a page of its own. [RELEASING.md](../RELEASING.md) says when to change them.
