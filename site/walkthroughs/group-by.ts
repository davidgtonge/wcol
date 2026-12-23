/** "Following a GROUP BY": one real run, from the row groups to the answer. */

import { listed, number, type Part, sql, steps, sum, table } from "./parts.ts";
import { planFigure } from "./plan-figure.ts";
import type { Count, GroupBy } from "./record.ts";

/** The group whose way through the tasks the page marks. */
const FOLLOWED = "iPhone";

const mark = (group: string) => (group === FOLLOWED ? `<mark>${group}</mark>` : group);
const counts = (list: readonly Count[]) => list.map(([group, count]) => [mark(group), number(count)]);
const beside = (...tables: readonly (readonly [title: string, html: string])[]) => `<div class="beside">${tables.map(([title, html]) => `<div><h3>${title}</h3>${html}</div>`).join("")}</div>`;
const byCount = (list: readonly Count[]) => [...list].sort((a, b) => b[1] - a[1]);

export function groupByPage({ sql: query, rowGroups, scans, reducers, answer }: GroupBy): string {
  const [first, second] = scans.map(({ units }) => listed(units.map((unit) => unit + 1)));
  const allCounts = scans.map(({ sent }) => byCount(sent.flatMap(({ counts }) => counts)));
  const groups = sum(reducers.map(({ totals }) => totals.length));
  const home = reducers.findIndex(({ totals }) => totals.some(([group]) => group === FOLLOWED));
  const partOf = (scan: number, group: string) => scans[scan]!.sent.flatMap(({ counts }) => counts).find(([name]) => name === group)?.[1];
  const sentOn = sum(reducers.map(({ sent }) => sent.length));

  const parts: readonly Part[] = [
    {
      title: "Read one column",
      body: `<p>Scan 1 took row groups ${first} and scan 2 took ${second}. The query names one column, so that is all they read. Most rows have no model, so it takes little space.</p>
${table(["", "Rows", "Bytes read"], scans.map(({ rows, bytes }, scan) => [`Scan ${scan + 1}`, number(rows), number(bytes)]))}`,
    },
    {
      title: "Filter and count",
      body: `<p>Each scan drops the rows without a model while it decodes them. It counts the rest straight away, in a small table of its own called the combiner. Some models, like ${mark(FOLLOWED)}, turn up in both.</p>
${beside(...allCounts.map((list, scan) => [`Scan ${scan + 1}`, table(["Model", "Rows"], counts(list))] as const))}`,
    },
    {
      title: "Split by hash",
      body: `<p>Now each scan sends its counts on. A hash of the model picks the reducer, and every scan uses the same hash. So both counts for ${mark(FOLLOWED)} go to reducer ${home + 1}, and the scans need not talk to each other.</p>
${table(["", ...reducers.map((_, reducer) => `To reducer ${reducer + 1}`)], scans.map(({ sent }, scan) => [`Scan&nbsp;${scan + 1}`, ...sent.map(({ counts, bytes }) => `${listed(counts.map(([group]) => mark(group)))} <small>${bytes} bytes</small>`)]))}
<p>That is ${number(sum(scans.flatMap(({ sent }) => sent.map(({ bytes }) => bytes))))} bytes in all, for ${number(sum(allCounts.flat().map(([, count]) => count)))} rows. If counting early did not make the data smaller, the scans would stop doing it and send rows instead.</p>`,
    },
    {
      title: "Merge",
      body: `<p>Each reducer adds up the counts it gets. No other task has any part of its groups, so its totals are final.</p>
${beside(...reducers.map(({ totals }, reducer) => [`Reducer ${reducer + 1}`, table(["Model", "Scan 1", "Scan 2", "Total"], totals.map(([group, total]) => [mark(group), ...scans.map((_, scan) => number(partOf(scan, group) ?? 0)), number(total)]))] as const))}`,
    },
    {
      title: "Finish",
      body: `<p>The query wants the first ${answer.rows.length}. A model outside its own reducer's first ${answer.rows.length} cannot be among them, so each reducer sends no more than that. The finaliser puts ${sentOn} rows in order and keeps ${answer.rows.length}. That is the answer.</p>
${table(["Model", "Rows"], counts(answer.rows.map(([group, count]) => [String(group), Number(count)] as const)))}`,
    },
  ];
  const figure = planFigure(
    { rowGroups: Array.from({ length: rowGroups }, () => ({ note: "", read: true })), scans: scans.map(({ units }) => units), reducers: reducers.length },
    `The tasks of this run. Those of this step stand out.`,
    { rowGroups: "1", scans: "1 2", split: "3", reducers: "4", finaliser: "5" },
  );

  return `<p>This is one run of a query over our sample, recorded when this page was built. It counts the page views from each model of phone.</p>
${sql(query)}
<p>There are only ${groups} models, so WCOL would normally <a href="/how-it-works/plan/">leave out the reducers</a>. We asked for two, to show what they do. Watch ${mark(FOLLOWED)} as you step through.</p>
${steps(figure, parts)}`;
}
