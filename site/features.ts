/** What each host runs, as the Docs page shows it. Each cell was tried on the release; the finer rules are in `docs/sql.md`. */

import { MAIN } from "./pages.ts";

type Status = "yes" | "soon" | "no";

/** On your machine, in the browser and on Cloudflare. "soon" is only for what `ROADMAP.md` has. */
type Feature = readonly [name: string, hosts: readonly [Status, Status, Status], note?: string];

const HOSTS = ["Your machine", "Browser", "Cloudflare"];
const STATUS: Record<Status, string> = { yes: "Supported", soon: "Coming soon", no: "Not supported" };

const EVERYWHERE = ["yes", "yes", "yes"] as const;
const NOWHERE = ["no", "no", "no"] as const;

const FEATURES: readonly { readonly group: string; readonly rows: readonly Feature[] }[] = [
  {
    group: "Files",
    rows: [
      ["Parquet, with Snappy, ZSTD or no compression", EVERYWHERE],
      ["Parquet with GZIP, LZ4 or Brotli", NOWHERE, "On your machine, GZIP needs a build from source with <code>--features gzip</code>."],
      ["Numbers, booleans, text, dates, times, UUIDs, and decimals of up to 18 digits", EVERYWHERE],
      ["Nested columns, wider decimals, intervals and INT96 timestamps", NOWHERE],
      ["A Parquet file at a URL", EVERYWHERE, "Its server must answer range requests."],
      ["A Parquet file in S3", ["yes", "no", "no"], `It uses <a href="/docs/command/#files-in-s3-and-at-urls">the settings of the AWS tools</a>. Cloudflare reads from R2.`],
      ["Several files read as one table", ["yes", "no", "yes"]],
      ["CSV", ["yes", "no", "no"], "A table of CSV has one file."],
      ["Iceberg tables", ["soon", "soon", "yes"], `They need <a href="/docs/deploy/#iceberg-catalogs">a build with Iceberg</a>.`],
    ],
  },
  {
    group: "Queries",
    rows: [
      ["<code>WHERE</code>, <code>GROUP BY</code>, <code>GROUP BY ALL</code>, <code>HAVING</code>, <code>ORDER BY</code> and <code>ORDER BY ALL</code> with <code>NULLS FIRST</code> or <code>LAST</code>, <code>LIMIT</code>, <code>DISTINCT</code>", EVERYWHERE],
      ["<code>WITH</code>, queries in <code>FROM</code>, <code>UNION</code>, <code>INTERSECT</code>, <code>EXCEPT</code>, <code>IN (SELECT …)</code>, and subqueries of one value", EVERYWHERE],
      ["<code>EXISTS</code>, and subqueries that refer to the outer row", EVERYWHERE],
      ["<code>SELECT *</code> and <code>SELECT t.*</code>, of a join too", EVERYWHERE],
      ["More groups than fit in memory", EVERYWHERE, "They go to disk: in the browser to its private storage, on Cloudflare to R2."],
      ["<code>ROLLUP</code>, <code>CUBE</code>, <code>GROUPING SETS</code>", EVERYWHERE, "Not by a boolean."],
      ["<code>WITH RECURSIVE</code>, <code>PIVOT</code>", NOWHERE],
    ],
  },
  {
    group: "Joins",
    rows: [
      [
        "<code>INNER</code>, <code>LEFT</code>, <code>RIGHT</code>, <code>FULL</code>, <code>SEMI</code> and <code>ANTI JOIN</code>, with <code>ON</code> or <code>USING</code>, and tables listed by commas",
        EVERYWHERE,
      ],
      ["Joins of several files", ["yes", "soon", "yes"], "What does not fit in memory goes to disk, or to R2 on Cloudflare."],
      ["Joins with no equality in <code>ON</code>, and <code>NATURAL JOIN</code>", NOWHERE],
    ],
  },
  {
    group: "Aggregates",
    rows: [
      ["<code>COUNT</code>, <code>SUM</code>, <code>AVG</code>, <code>MIN</code>, <code>MAX</code>, and <code>FILTER (WHERE …)</code>", EVERYWHERE],
      ["<code>COUNT(DISTINCT x)</code> and, of numbers, <code>APPROX_COUNT_DISTINCT</code>", EVERYWHERE],
      ["<code>STDDEV</code>, <code>VARIANCE</code>, <code>COVAR</code> and <code>CORR</code>, of a sample or a population", EVERYWHERE],
      [
        "<code>MEDIAN</code>, <code>QUANTILE_CONT</code>, <code>QUANTILE_DISC</code>, and <code>PERCENTILE_CONT</code> and <code>PERCENTILE_DISC</code> <code>WITHIN GROUP</code>",
        EVERYWHERE,
        "Not beside a <code>STDDEV</code> or its like. The different values of one group must fit in memory.",
      ],
      ["<code>STRING_AGG</code>", NOWHERE],
    ],
  },
  {
    group: "Window functions",
    rows: [
      ["<code>ROW_NUMBER</code>, <code>RANK</code>, <code>DENSE_RANK</code>, <code>PERCENT_RANK</code>, <code>CUME_DIST</code>, <code>NTILE</code>, and <code>COUNT</code>, <code>SUM</code>, <code>AVG</code> with <code>ROWS</code> frames", EVERYWHERE],
      ["<code>QUALIFY</code>", EVERYWHERE],
      ["<code>LAG</code>, <code>LEAD</code>, <code>FIRST_VALUE</code>, <code>LAST_VALUE</code>, <code>MIN</code>, <code>MAX</code>", EVERYWHERE, "Not of text."],
      ["<code>RANGE</code> frames by a distance", NOWHERE],
    ],
  },
  {
    group: "Expressions",
    rows: [
      ["Arithmetic, <code>CASE WHEN</code>, <code>CASE x WHEN</code>, <code>COALESCE</code>, <code>ROUND</code>, casts of numbers and of text to numbers, <code>TRY_CAST</code>", EVERYWHERE],
      ["<code>SQRT</code>, <code>LN</code>, <code>LOG</code>, <code>EXP</code>, <code>POWER</code>", EVERYWHERE],
      ["<code>LIKE</code>, regular expressions and common text functions", EVERYWHERE, "Without <code>\\b</code> and <code>\\p</code>."],
      ["<code>EXTRACT</code>, <code>DATE_TRUNC</code>, <code>DATE_DIFF</code>, <code>STRFTIME</code>, adding an <code>INTERVAL</code>, and comparing dates", EVERYWHERE],
    ],
  },
  {
    group: "Output and tools",
    rows: [
      ["Rows as JSON", EVERYWHERE],
      ["Results as Parquet files", ["yes", "no", "yes"]],
      [`<a href="/docs/install/#nodejs">A Node.js package</a>`, ["yes", "no", "no"]],
      [`<a href="/docs/python/">A Python package</a>`, ["soon", "no", "no"], "Build it from source until then."],
      ["Answers as Arrow, for programs in Rust", ["yes", "no", "no"], `In <a href="${MAIN}/docs/arrow.md">a build with Arrow</a>.`],
      ["A dbt adapter", ["soon", "no", "no"]],
    ],
  },
];

export function featureTable(): string {
  const cell = (status: Status) => `<td class="${status}">${STATUS[status]}</td>`;
  const row = ([name, hosts, note]: Feature) => `<tr><th scope="row">${name}${note ? `<small>${note}</small>` : ""}</th>${hosts.map(cell).join("")}</tr>`;
  const group = ({ group, rows }: (typeof FEATURES)[number]) => `<tbody>
<tr><th scope="rowgroup" colspan="${HOSTS.length + 1}">${group}</th></tr>
${rows.map(row).join("\n")}
</tbody>`;
  return `<table class="features">
<thead><tr><td></td>${HOSTS.map((host) => `<th scope="col">${host}</th>`).join("")}</tr></thead>
${FEATURES.map(group).join("\n")}
</table>`;
}
