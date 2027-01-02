/** The Benchmarks page: ClickBench's published results, WCOL against DuckDB in CI, and all three engines on one machine as memory and cores change. */

import { type Axis, finishedPanel, heatPanel, heatScale, legend, linePanel, lookOf, type Measure, ratioChart, type Row, rowsPanel, type Scale, secondsText, startupPanel } from "./charts.ts";
import { contents, type Entry } from "./contents.ts";
import { GITHUB, MAIN, snippet } from "./pages.ts";
import { type AgainstAthena, type Answer, athenaTotal, type BenchRow, type BenchRun, bestScored, type Cell, cellAt, CORES, costliest, daysOf, dayText, distinct, type Engine, ENGINES, fasterOn, type Grid, type InLittleMemory, listed, type LowMemory, meanRatio, memoryName, middleStartup, NAME, type Published, scoresAt, threadsName, timesAsFast, totalSeconds } from "./results.ts";

/** The runner and its method are on a branch of their own, in draft pull request #75. */
const METHOD = `${GITHUB}/blob/ff5251f5/docs/matrix.md`;

/** A heading and what is under it. Links from other places name its id, so an id stays as it is. */
type Section = { readonly id: string; readonly title: string; readonly body: string; readonly parts?: readonly Section[] };

const sectionHtml = ({ id, title, body, parts = [] }: Section, level: 2 | 3): string =>
  [`<section>\n<h${level} id="${id}">${title}</h${level}>\n${body}\n</section>`, ...parts.map((part) => sectionHtml(part, 3))].join("\n\n");

const entryOf = ({ id, title, parts }: Section): Entry => ({ href: `#${id}`, title, parts: parts?.map(entryOf) });

/** One of a cell's totals as text, or how many queries it finished. */
const totalText = (cell: Cell, seconds: number | null) => (seconds === null ? `${cell.finished} of ${cell.answers.length}` : `${seconds.toFixed(1)} s`);
const resultText = (cell: Cell) => totalText(cell, cell.seconds);

/** Queries in order, runs of them shortened: "Q4, Q8 to Q11". */
function shortened(queries: readonly string[]): string {
  const runs: number[][] = [];
  for (const query of queries.map((name) => Number(name.slice(1)))) {
    if (runs.at(-1)?.at(-1) === query - 1) runs.at(-1)!.push(query);
    else runs.push([query]);
  }
  return runs.flatMap((run) => (run.length > 2 ? [`Q${run[0]} to Q${run.at(-1)}`] : run.map((query) => `Q${query}`))).join(", ");
}

const table = (head: readonly string[], rows: readonly (readonly string[])[]) =>
  `<div class="scroll"><table>
<thead><tr>${head.map((cell) => `<th>${cell}</th>`).join("")}</tr></thead>
<tbody>
${rows.map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`).join("\n")}
</tbody>
</table></div>`;

const versionOf = (cells: readonly Cell[], engine: Engine) => cells.find((cell) => cell.engine === engine)!.version;

/** The budgets: three quarters of the limit, and the limits where they were something else. */
function budgets(cells: readonly Cell[]): string {
  const others = distinct(cells.filter((cell) => cell.budgetMib !== cell.memoryMib * 0.75).map((cell) => cell.memoryMib)).map((mib) => {
    const [budget, ...more] = distinct(cells.filter((cell) => cell.memoryMib === mib).map((cell) => cell.budgetMib));
    if (more.length > 0) throw new Error(`the engines' budgets differ at ${mib} MiB`);
    return `${memoryName(budget!)} of ${memoryName(mib)}`;
  });
  return `three quarters of it${others.length > 0 ? `, but ${listed(others)}` : ""}`;
}

/** Cells by cores, such as "1 core with 1 GiB and 2 GiB; 2 cores with 4 GiB". */
const configurations = (cells: readonly Cell[]) =>
  distinct(cells.map((cell) => cell.threads))
    .map((threads) => `${threadsName(threads)} with ${listed(distinct(cells.filter((cell) => cell.threads === threads).map((cell) => cell.memoryMib)).map(memoryName))}`)
    .join("; ");

export function benchmarks({ x86, arm }: { readonly x86: BenchRun; readonly arm: BenchRun }, { machine, cells }: Grid, published: readonly Published[], lowMemory: readonly LowMemory[], inLittleMemory: readonly InLittleMemory[], athena: AgainstAthena): string {
  const meanText = (rows: readonly BenchRow[]) => `${meanRatio(rows).toFixed(2)}×`;
  const runLink = (run: string, text: string) => `<a href="${GITHUB}/actions/runs/${run}">${text}</a>`;
  const commitLink = (commit: string) => `<a href="${GITHUB}/commit/${commit}">${commit}</a>`;
  const ofRun = (arch: string, run: BenchRun) => [`${arch} (${run.cpu})`, totalSeconds(run, "wcolMs"), totalSeconds(run, "duckdbMs"), meanText(run.rows), `${run.rows.filter((row) => row.ratio < 1).length} of ${run.rows.length}`];
  const matched = (run: BenchRun) => run.rows.filter((row) => row.matched);
  const slower = x86.rows.filter((row) => row.ratio > 1).map((row) => row.query);
  const timingsOf = (row: BenchRow) => [row.wcolMs.toFixed(1), row.duckdbMs.toFixed(0), row.ratio.toFixed(2)];
  const timings = table(
    ["Query", "x86-64 WCOL", "DuckDB", "Ratio", "arm64 WCOL", "DuckDB", "Ratio"],
    x86.rows.map((row, i) => [row.query, ...timingsOf(row), ...timingsOf(arm.rows[i]!)]),
  );

  const at = (engine: Engine, threads: number, memoryMib: number) => cellAt(cells, engine, threads, memoryMib);
  const seconds = (engine: Engine, threads: number, memoryMib: number) => `${at(engine, threads, memoryMib).seconds!.toFixed(0)}&nbsp;s`;
  const startup = (engine: Engine) => `${middleStartup(cells, engine).toFixed(0)}&nbsp;ms`;
  const wcol = cells.filter((cell) => cell.engine === "wcol");
  /** The limits at which the number of cores was varied. */
  const [LITTLE, PLENTY] = [2048, 32768];
  const atCores = cells.filter((cell) => cell.threads === CORES);
  const byCoresAt = (memoryMib: number) => cells.filter((cell) => cell.memoryMib === memoryMib);
  const totals = cells.flatMap((cell) => cell.seconds ?? []);
  const [least, most] = [Math.min(...totals) * 0.95, Math.max(...totals) * 1.1];
  /** Twice the time is a step up of the same size anywhere. */
  const totalTime: Measure = {
    of: (cell) => cell.seconds,
    text: resultText,
    height: (seconds) => Math.log2(seconds / least) / Math.log2(most / least),
    ticks: Array.from({ length: 12 }, (_, i) => 5 * 2 ** i).filter((seconds) => seconds >= least && seconds <= most),
    tick: (seconds) => `${seconds} s`,
    end: (seconds) => `${seconds.toFixed(0)} s`,
  };

  const byMemory: Axis = { label: "Memory limit, GiB", of: (cell) => cell.memoryMib, ticks: distinct(atCores.map((cell) => cell.memoryMib)), tick: (mib) => `${mib / 1024}`, name: memoryName };
  const byCores = (memoryMib: number): Axis => ({
    label: "Cores",
    of: (cell) => cell.threads,
    ticks: distinct(byCoresAt(memoryMib).map((cell) => cell.threads)),
    tick: (threads) => (threads > CORES ? threadsName(threads) : `${threads}`),
    name: threadsName,
    solidTo: CORES,
  });
  /** How many times faster a cell is than its engine on one core with as much memory. */
  const gainOf = (cell: Cell) => at(cell.engine, 1, cell.memoryMib).seconds! / cell.seconds!;
  const gain: Measure = {
    of: gainOf,
    text: (cell) => `${gainOf(cell).toFixed(1)}×`,
    height: (times) => Math.log2(times) / Math.log2(CORES),
    ticks: byCores(LITTLE).ticks,
    tick: (times) => `${times}×`,
    end: (times) => `${times.toFixed(1)}×`,
    guide: (x, y) => `<path class="cap" d="M${x(1)} ${y(1)}L${x(CORES)} ${y(CORES)}"/><text x="${x(2.8) - 14}" y="${y(2.8) + 3.5}" text-anchor="end">Perfect scaling</text>`,
  };
  /** The engines by what they gain from all the cores, the most first. */
  const gains = (memoryMib: number) => ENGINES.map((engine) => ({ engine, times: gainOf(at(engine, CORES, memoryMib)) })).sort((a, b) => b.times - a.times);
  const gainsText = (memoryMib: number) => {
    const [first, ...rest] = gains(memoryMib);
    return `${NAME[first!.engine]} got ${first!.times.toFixed(1)} times faster, ${listed(rest.map(({ engine, times }) => `${NAME[engine]} ${times.toFixed(1)}`))}`;
  };
  const scaleBetter = gains(PLENTY).slice(0, gains(PLENTY).findIndex(({ engine }) => engine === "wcol")).map(({ engine }) => NAME[engine]);
  /** What WCOL's queries of a second or more on one core gain from all the cores, the least first. */
  const queryGains = at("wcol", 1, PLENTY)
    .answers.map((answer, i) => ({ query: answer.query, oneCoreMs: answer.ms, times: answer.ms / at("wcol", CORES, PLENTY).answers[i]!.ms }))
    .filter(({ oneCoreMs }) => oneCoreMs >= 1000)
    .sort((a, b) => a.times - b.times);
  /** The part of its total an engine saves with two threads a core. */
  const threadsSave = (engine: Engine) => {
    const percent = Math.round(100 * (1 - at(engine, 2 * CORES, PLENTY).seconds! / at(engine, CORES, PLENTY).seconds!));
    return percent > 0 ? `${percent}%` : "nothing";
  };
  /** WCOL's total over ClickHouse's at each number of cores, with plenty of memory. */
  const behind = byCoresAt(PLENTY).filter((cell) => cell.engine === "wcol").map((cell) => cell.seconds! / at("clickhouse", cell.threads, PLENTY).seconds!);
  if (Math.min(...behind) < 1) throw new Error("the text on more cores is no longer true: ClickHouse is not the faster at every step");

  const failing = cells.filter((cell) => cell.seconds === null);
  const failingLimits = distinct(failing.map((cell) => cell.memoryMib)).reverse();
  const finishedPanels = distinct(failing.map((cell) => cell.threads)).map((threads) =>
    finishedPanel(threads, failingLimits, cells.filter((cell) => cell.threads === threads && failingLimits.includes(cell.memoryMib))),
  );

  /** A row a configuration, with one of the cells' numbers for each engine. */
  const byConfiguration = (text: (cell: Cell) => string) =>
    table(
      ["Cores", "Memory", ...ENGINES.map((engine) => NAME[engine])],
      wcol.map(({ threads, memoryMib }) => [threadsName(threads), memoryName(memoryMib), ...ENGINES.map((engine) => text(at(engine, threads, memoryMib)))]),
    );
  /** A chart's row for a configuration. */
  const rowOf = ({ threads, memoryMib }: Cell, items: Row["items"]): Row => ({ name: `${threadsName(threads)}, ${memoryName(memoryMib)}`, group: threads, items });
  const coldRows = wcol.map((cell) =>
    rowOf(
      cell,
      ENGINES.map((engine) => at(engine, cell.threads, cell.memoryMib)).map((one) => ({ engine: one.engine, look: lookOf(one), text: totalText(one, one.coldSeconds), value: one.coldSeconds })),
    ),
  );
  const scoredFirst = bestScored(cells, "wcol", "with startup").length;
  const clickhouseBest = bestScored(cells, "clickhouse", "without startup");
  const coldTotals = cells.flatMap((cell) => cell.coldSeconds ?? []);
  const coldScale: Scale = { range: [Math.min(...coldTotals) * 0.9, Math.max(...coldTotals) * 1.05], ticks: [30, 60, 120, 240], tick: (value) => `${value} s` };
  const coldTotalsAt = ({ threads, memoryMib }: Cell) => ENGINES.flatMap((engine) => at(engine, threads, memoryMib).coldSeconds ?? []);
  const [wcolLowest, clickhouseLowest] = (["wcol", "clickhouse"] as const).map((engine) =>
    cells.filter((cell) => cell.engine === engine && cell.coldSeconds !== null && cell.coldSeconds === Math.min(...coldTotalsAt(cell))),
  ) as [Cell[], Cell[]];
  const failuresTable = table(
    ["Cores", "Memory", "Engine", "Queries it did not finish"],
    failing.map((cell) => {
      const missing = cell.answers.filter((answer) => answer.failure !== null);
      const reasons = [...new Set(missing.map((answer) => answer.failure))].map((reason) => `${shortened(missing.filter((answer) => answer.failure === reason).map((answer) => answer.query))} (${reason})`);
      return [threadsName(cell.threads), memoryName(cell.memoryMib), NAME[cell.engine], reasons.join("; ")];
    }),
  );

  const TRIES = [{ title: "Hot", of: (answer: Answer) => answer.ms }, { title: "Cold", of: (answer: Answer) => answer.coldMs }] as const;
  const OTHERS = ["duckdb", "clickhouse"] as const;
  const against = (cell: Cell, engine: Engine, of: (answer: Answer) => number) => timesAsFast(cell, at(engine, cell.threads, cell.memoryMib), of);
  const timesText = (times: number) => `${times.toFixed(2)}×`;
  const timesScale: Scale = { range: [0.45, 4.2], ticks: [0.5, 1, 2, 4], tick: (value) => `${value}×`, turn: { at: 1, below: "WCOL slower", above: "WCOL faster" } };
  const timesPanels = TRIES.map(({ title, of }) => {
    const rows = wcol.map((cell) =>
      rowOf(
        cell,
        OTHERS.map((engine) => {
          const { times, queries } = against(cell, engine, of);
          return { engine, look: queries === cell.answers.length ? "solid" : "hollow", text: timesText(times), value: times };
        }),
      ),
    );
    return rowsPanel(title, rows, timesScale);
  });
  const timesTable = table(
    ["Cores", "Memory", ...OTHERS.flatMap((engine) => TRIES.map(({ title }) => `${NAME[engine]}, ${title.toLowerCase()}`))],
    wcol.map((cell) => [
      threadsName(cell.threads),
      memoryName(cell.memoryMib),
      ...OTHERS.flatMap((engine) => TRIES.map(({ of }) => against(cell, engine, of)).map(({ times, queries }) => `${timesText(times)}${queries === cell.answers.length ? "" : ` (${queries} queries)`}`)),
    ]),
  );
  /** Hot, where both engines finished every query. */
  const hotAgainst = (engine: Engine) =>
    wcol.filter((cell) => cell.seconds !== null && at(engine, cell.threads, cell.memoryMib).seconds !== null).map((cell) => ({ memoryMib: cell.memoryMib, times: against(cell, engine, TRIES[0].of).times }));
  const [duckdbTimes, clickhouseTimes] = [hotAgainst("duckdb").map(({ times }) => times), hotAgainst("clickhouse")];
  /** ClickHouse is the faster one from this limit up, and at none below it. */
  const clickhouseFrom = Math.min(...clickhouseTimes.filter(({ times }) => times < 0.995).map(({ memoryMib }) => memoryMib));
  if (Math.min(...duckdbTimes) < 1 || clickhouseTimes.some(({ memoryMib, times }) => memoryMib >= clickhouseFrom && times >= 0.995)) throw new Error("the text beside the times-faster chart is no longer true");

  const publishedOn = [...new Set(published.map(({ machine }) => machine))].map((name) => published.filter((one) => one.machine === name));
  const [smallest, largest] = [publishedOn[0]![0]!, publishedOn.at(-1)![0]!];
  const publishedPanels = (["hot", "cold"] as const).map((metric) =>
    rowsPanel(
      metric === "hot" ? "Hot" : "Cold",
      // "-48xl" would not fit; the table has the full names.
      publishedOn.map((row) => ({ name: `${memoryName(row[0]!.memoryMib)}, ${row[0]!.machine.replace("-48xl", "")}`, group: 0, items: row.map((one) => ({ engine: one.against, look: "solid", text: timesText(one[metric]), value: one[metric] })) })),
      timesScale,
    ),
  );
  const publishedTable = table(
    ["Machine", "vCPUs", "Memory", ...OTHERS.flatMap((engine) => [`${NAME[engine]}, hot`, `${NAME[engine]}, cold`])],
    publishedOn.map((row) => [row[0]!.machine, `${row[0]!.vcpus}`, memoryName(row[0]!.memoryMib), ...row.flatMap(({ hot, cold }) => [timesText(hot), timesText(cold)])]),
  );
  const overDuckdb = published.filter((one) => one.against === "duckdb").flatMap(({ hot, cold }) => [hot, cold]);
  const overClickhouse = published.filter((one) => one.against === "clickhouse");
  /** ClickHouse is the faster one, hot, from this much memory up, and at none below it. */
  const publishedFrom = Math.min(...overClickhouse.filter(({ hot }) => hot < 1).map(({ memoryMib }) => memoryMib));
  if (overClickhouse.some(({ memoryMib, hot, cold }) => cold <= 1 || hot < 1 !== memoryMib >= publishedFrom)) throw new Error("the text beside ClickBench's published results is no longer true");

  const heat = ENGINES.map((engine) => atCores.filter((cell) => cell.engine === engine));
  const heatLimits = heat[0]!.map((cell) => cell.memoryMib);
  const heatTable = table(
    ["Query", ...heat.flat().map((cell) => `${NAME[cell.engine]}, ${memoryName(cell.memoryMib)}`)],
    heat[0]![0]!.answers.map((answer, q) => [answer.query, ...heat.flat().map((cell) => secondsText(cell.answers[q]!))]),
  );
  /** How many queries took more than twice as long with the least memory as with the most. */
  const slowed = heat.map((some) => some[0]!.answers.filter((answer, q) => answer.failure !== null || answer.ms > 2 * some.at(-1)!.answers[q]!.ms).length);

  const inGib = (mib: number) => (mib / 1024).toFixed(1);
  const sizeText = (mib: number) => (mib === 0 ? "none" : `${inGib(mib)} GiB`);
  const [memoryLeast, memoryMost] = [Math.min(...atCores.map((cell) => cell.peakMemoryMib)) * 0.9, 9 * 1024];
  const peakMemory: Measure = {
    of: (cell) => cell.peakMemoryMib,
    text: (cell) => sizeText(cell.peakMemoryMib),
    height: (mib) => Math.log2(mib / memoryLeast) / Math.log2(memoryMost / memoryLeast),
    ticks: [1024, 2048, 4096, 8192],
    tick: (mib) => `${mib / 1024}`,
    end: inGib,
    guide: (x, y) => `<path class="cap" d="M${x(2048)} ${y(2048)}L${x(8192)} ${y(8192)}"/><text x="${x(5793) - 9}" y="${y(5793) + 3.5}" text-anchor="end">The limit</text>`,
  };
  const writtenMost = Math.max(...atCores.map((cell) => cell.writtenMib)) * 1.05;
  const written: Measure = {
    of: (cell) => cell.writtenMib,
    text: (cell) => sizeText(cell.writtenMib),
    height: (mib) => mib / writtenMost,
    ticks: [0, 1024, 2048, 3072, 4096].filter((mib) => mib < writtenMost),
    tick: (mib) => `${mib / 1024}`,
    end: inGib,
  };
  const writtenAt = (engine: Engine) => sizeText(at(engine, CORES, 4096).writtenMib);

  const [wcolMost, clickhouseMost] = [at("wcol", 6, 32768), at("clickhouse", 6, 32768)];
  const gap = costliest(wcolMost, clickhouseMost);
  const clickhouseAhead = wcol.filter((cell) => {
    const { seconds } = at("clickhouse", cell.threads, cell.memoryMib);
    return seconds !== null && cell.seconds !== null && seconds < cell.seconds;
  });

  const tightest = lowMemory.at(-1)!;

  const athenaFaster = athena.rows.filter((row) => row.athenaRepeat < row.repeat);
  const furthestBehind = athenaFaster.reduce((worst, row) => (row.repeat / row.athenaRepeat > worst.repeat / worst.athenaRepeat ? row : worst));
  const athenaTimes = (tries: string, wcolSeconds: number, athenaSeconds: number) => [tries, `${wcolSeconds.toFixed(0)} s`, `${athenaSeconds.toFixed(0)} s`, (wcolSeconds / athenaSeconds).toFixed(2)];

  const sections: readonly Section[] = [
    {
      id: "clickbench",
      title: "ClickBench's published results",
      body: `<p><a href="https://benchmark.clickhouse.com/">ClickBench</a> publishes its own results for WCOL. It ran WCOL on ${publishedOn.length} machines, from ${smallest.vcpus} vCPUs with ${memoryName(smallest.memoryMib)} of memory to ${largest.vcpus} with ${memoryName(largest.memoryMib)}, and WCOL answered all 43 queries on each. Here it is against DuckDB and ClickHouse reading the same Parquet file.</p>
<figure>
${legend(OTHERS, (engine) => `Against ${NAME[engine]}`)}
<div class="panels">
${publishedPanels.join("\n")}
</div>
<figcaption>How many times faster than the other engine WCOL is, on ClickBench's machines, the smallest first. It is the geometric mean over the queries, with 10 ms added to each time, as ClickBench does. Hot is the faster of a query's second and third tries. Cold is its first try and the time to start the engine.</figcaption>
</figure>
<p>WCOL was ${Math.min(...overDuckdb).toFixed(1)} to ${Math.max(...overDuckdb).toFixed(1)} times faster than DuckDB, hot and cold, on every machine. Cold, it was ${Math.min(...overClickhouse.map(({ cold }) => cold)).toFixed(1)} to ${Math.max(...overClickhouse.map(({ cold }) => cold)).toFixed(1)} times faster than ClickHouse. Hot, ClickHouse was up to ${(1 / Math.min(...overClickhouse.map(({ hot }) => hot))).toFixed(1)} times faster than WCOL with ${memoryName(publishedFrom)} or more, and a little slower with less.</p>
<details>
<summary>The numbers in a table</summary>
${publishedTable}
<p>Worked out from <a href="https://github.com/ClickHouse/ClickBench/tree/${smallest.commit}">ClickBench's results</a>, where WCOL's and ClickHouse's are of ${dayText(smallest.wcolDate)} and DuckDB's of ${dayText(smallest.againstDate)}.</p>
</details>`,
    },
    {
      id: "duckdb",
      title: "Against DuckDB 2.0.1",
      body: `${table(["CPU", "WCOL", "DuckDB", "WCOL / DuckDB", "WCOL faster on"], [ofRun("x86-64", x86), ofRun("arm64", arm)])}
<p>The ratio is the geometric mean over the queries, with 10 ms added to each time, as ClickBench does. Each engine had 4 threads and 12 GiB of memory on a 4-vCPU GitHub machine. Times are the fastest of five runs, with the file's footer already read.</p>
<p>WCOL's answers matched DuckDB's on ${matched(x86).length} queries. Q17 has a <code>LIMIT</code> without an <code>ORDER BY</code>, so it has many right answers and was only timed. It is also WCOL's largest lead: without it the ratios are ${meanText(matched(x86))} and ${meanText(matched(arm))}.</p>
<p>Joins are about level. Over the 22 queries of TPC-H, most of which join tables, WCOL took 0.91 to 0.93 times as long as DuckDB in ${runLink("53307916145", "our own run")}. DuckDB was faster on 7 or 8 of them. WCOL's answers were all right.</p>
<p>From ${runLink(x86.run, "this CI run")} on ${dayText(x86.date)}, of commit ${commitLink(x86.commit)}. The numbers are in <a href="${MAIN}/docs/results/${x86.file}">one CSV file</a>.</p>`,
      parts: [
        {
          id: "queries",
          title: "Query by query",
          body: `<figure>
${ratioChart(x86, arm)}
<figcaption>WCOL's time over DuckDB's, on a log scale. Dots left of 1× are queries where WCOL was faster. Filled dots are x86-64, hollow ones arm64. On x86-64, DuckDB was faster on ${slower.join(", ")}.</figcaption>
</figure>
<details>
<summary>All timings, in milliseconds</summary>
${timings}
</details>`,
        },
      ],
    },
    {
      id: "athena",
      title: "Against Athena, on Cloudflare",
      body: `<p>On Cloudflare, WCOL runs without a server of your own, as Amazon Athena does on AWS. Over ClickBench's 43 queries, one at a time, it took less time than Athena did in ClickBench's published results.</p>
${table(
  ["All 43 queries", "WCOL on Cloudflare", "Athena", "WCOL / Athena"],
  [
    athenaTimes("First try", athenaTotal(athena, "first"), athenaTotal(athena, "athenaFirst")),
    athenaTimes("Repeated: the faster of two more tries", athenaTotal(athena, "repeat"), athenaTotal(athena, "athenaRepeat")),
  ],
)}
<p>Repeated, WCOL was faster on ${athena.rows.length - athenaFaster.length} of the 43. Athena was faster on ${listed(athenaFaster.map(({ query }) => query))}. WCOL is furthest behind on ${furthestBehind.query}, at ${furthestBehind.repeat.toFixed(1)}&nbsp;s against ${furthestBehind.athenaRepeat.toFixed(1)}&nbsp;s.</p>
<p>What to know about the comparison:</p>
<ul>
<li>Both read the same single Parquet file of 14.8 GB, WCOL from R2 and Athena from S3. All times are what the client saw.</li>
<li>We ran WCOL on ${dayText(athena.date)}. Athena's times are ClickBench's, of ${dayText(athena.athenaDate)}. We did not run Athena ourselves.</li>
<li>ClickBench also has Athena reading the same data cut into 100 files. That took 92 s for the first tries, a little less than WCOL with the one file, and 83 s repeated.</li>
<li>WCOL's queries followed one another, so most found containers already running. They wait 5 minutes for the next query, and waiting costs money. A query after a longer pause has to start them again.</li>
<li>We have not compared many queries at once, or what each costs.</li>
</ul>
<p>WCOL's answers matched DuckDB's on 42 queries. Q17 has many right answers, so it was only timed.</p>
<details>
<summary>All timings, in seconds</summary>
${table(
  ["Query", "WCOL, first", "Athena, first", "WCOL, repeated", "Athena, repeated"],
  athena.rows.map((row) => [row.query, ...[row.first, row.athenaFirst, row.repeat, row.athenaRepeat].map((time) => time.toFixed(2))]),
)}
</details>
<p>The numbers are in <a href="${MAIN}/docs/results/${athena.file}">one CSV file</a>. <a href="${MAIN}/docs/benchmarks.md#against-athena">How we ran it</a>.</p>`,
    },
    {
      id: "one-machine",
      title: "On one machine",
      body: `<p>How long do ClickBench's 43 queries take as an engine gets more memory and more cores, and which engines still finish when it has little? On ${daysOf(cells)} we ran WCOL, at commit ${commitLink(wcol[0]!.version)}, DuckDB and ClickHouse on one machine, under the same limits.</p>
<p>With plenty of memory, ClickHouse is the fastest. On 6 cores with 32 GiB it took ${seconds("clickhouse", 6, 32768)}, WCOL ${seconds("wcol", 6, 32768)} and DuckDB ${seconds("duckdb", 6, 32768)}. With less memory, WCOL slows down the least. On 6 cores with 2 GiB it took ${seconds("wcol", 6, 2048)}, ClickHouse ${seconds("clickhouse", 6, 2048)} and DuckDB ${seconds("duckdb", 6, 2048)}.</p>
${legend(ENGINES, (engine) => NAME[engine])}`,
      parts: [
        {
          id: "times-faster",
          title: "WCOL against DuckDB and ClickHouse",
          body: `<figure>
${legend(OTHERS, (engine) => `Against ${NAME[engine]}`)}
<div class="panels">
${timesPanels.join("\n")}
</div>
<figcaption>How many times faster than the other engine WCOL is, on the same geometric mean as above, where every query counts the same. Hot is a query that has run before, and cold is its first try. A hollow mark counts only the queries that both engines finished.</figcaption>
</figure>
<p>Hot, where both engines finished every query, WCOL was ${Math.min(...duckdbTimes).toFixed(1)} to ${Math.max(...duckdbTimes).toFixed(1)} times faster than DuckDB. With ${memoryName(clickhouseFrom)} or more, ClickHouse was up to ${(1 / Math.min(...clickhouseTimes.map(({ times }) => times))).toFixed(1)} times faster than WCOL. With less memory WCOL was level with it or up to ${Math.max(...clickhouseTimes.map(({ times }) => times)).toFixed(1)} times faster.</p>
<details>
<summary>The numbers in a table</summary>
${timesTable}
</details>`,
        },
        {
          id: "behind",
          title: "Where WCOL is behind",
          body: `<p>ClickHouse's total was lower than WCOL's in ${clickhouseAhead.length} of the ${wcol.length} configurations: ${configurations(clickhouseAhead)}.</p>
<p>On 6 cores with 32 GiB, ClickHouse was faster than WCOL on ${fasterOn(clickhouseMost, wcolMost)} of the 43 queries. ${gap.queries.length} of them, ${listed(gap.queries)}, make up ${gap.seconds.toFixed(0)} of the ${(wcolMost.seconds! - clickhouseMost.seconds!).toFixed(0)} seconds between the two. Most of them group or count columns with many different values, such as URLs and user IDs.</p>
<p>A few slow queries decide a total. On 6 cores with 4 GiB WCOL's total is lower than ClickHouse's, yet ClickHouse was still faster on ${fasterOn(at("clickhouse", 6, 4096), at("wcol", 6, 4096))} of the 43.</p>
<p>On 19 December we ran ClickHouse 27.1 and an older WCOL build, commit ${commitLink("dbf2467")}, on the GitHub machines. WCOL took 2.0× ClickHouse's time on x86-64 and 1.6× on arm64, and was slower on 41 and 39 of the 43 queries. It is furthest behind on queries with many groups and on exact distinct counts. <a href="${MAIN}/docs/benchmarks.md#against-clickhouse-in-a-lab-run">Setup and results</a>.</p>`,
        },
        {
          id: "startup",
          title: "Startup and cold queries",
          body: `<figure>
<div class="panels">
${startupPanel(cells)}
<p>WCOL starts and answers a small query in ${startup("wcol")}, and DuckDB in ${startup("duckdb")}. ClickHouse is a server, and it takes ${startup("clickhouse")} until it answers. That happens once, not for every query.</p>
</div>
<figcaption>The middle time of the ${wcol.length} configurations, with nothing in the file cache. The thin line goes from the shortest to the longest.</figcaption>
</figure>
<figure>
<div class="panels">
${rowsPanel("All 43 queries, cold", coldRows, coldScale)}
<p>WCOL had the lowest cold total in ${wcolLowest.length} of the ${wcol.length} configurations, and ClickHouse in ${clickhouseLowest.length}: ${configurations(clickhouseLowest)}.</p>
</div>
<figcaption>Total time for the 43 queries run cold: the first try of each, with the data file not yet in memory. Further left is faster. A hollow mark is an engine that did not finish every query, so it has no total. 12 threads are two on each of the ${CORES} cores.</figcaption>
</figure>
<p>Unlike that total, ClickBench's cold score adds the time to start to the first try of every query, and then counts every query the same. By that score WCOL came first in ${scoredFirst === wcol.length ? "all" : `${scoredFirst} of the`} ${wcol.length} configurations. Without the time to start, ClickHouse would come first in ${clickhouseBest.length} of them, all with ${memoryName(Math.min(...clickhouseBest.map((cell) => cell.memoryMib)))} or more.</p>
<details>
<summary>The numbers in a table</summary>
<p>Time to start:</p>
${byConfiguration((cell) => `${cell.startupMs.toFixed(0)} ms`)}
<p>Total time for the first try, or how many of the 43 queries the engine finished:</p>
${byConfiguration((cell) => totalText(cell, cell.coldSeconds))}
<p>ClickBench's cold score, where 1.00 is the fastest engine at every query:</p>
${byConfiguration((cell) => scoresAt(cells, cell, "with startup")[ENGINES.indexOf(cell.engine)]!.toFixed(2))}
</details>`,
        },
      ],
    },
    {
      id: "cores",
      title: "More cores",
      body: `<figure>
<div class="panels">
${linePanel(`${memoryName(PLENTY)}: times faster than on 1 core`, byCoresAt(PLENTY), byCores(PLENTY), gain)}
${linePanel(`${memoryName(PLENTY)}: total time`, byCoresAt(PLENTY), byCores(PLENTY), totalTime)}
</div>
<figcaption>The first chart sets each engine against its own time on 1 core. With perfect scaling, twice the cores would take half the time. The second shows the times themselves, because an engine that scales well can still be the slower one. The machine has ${CORES} cores and ${2 * CORES} threads, two on each core. So the last step, the dashed one, adds threads and not cores.</figcaption>
</figure>
<p>From 1 core to ${CORES}, ${gainsText(PLENTY)}.${scaleBetter.length === 0 ? "" : ` So ${listed(scaleBetter)} ${scaleBetter.length === 1 ? "scales" : "scale"} better than WCOL here.`} Of WCOL's queries that take a second or more on 1 core, ${listed(queryGains.slice(0, 3).map(({ query, times }) => `${query} (${times.toFixed(1)} times)`))} gain the least.</p>
<p>ClickHouse was the fastest at every step: WCOL took ${Math.min(...behind).toFixed(1)} to ${Math.max(...behind).toFixed(1)} times as long. Going from ${CORES} threads to ${2 * CORES} on the same ${CORES} cores saved WCOL ${threadsSave("wcol")} of its time, DuckDB ${threadsSave("duckdb")} and ClickHouse ${threadsSave("clickhouse")}.</p>
<figure>
<div class="panels">
${linePanel(`${memoryName(LITTLE)}: total time`, byCoresAt(LITTLE), byCores(LITTLE), totalTime)}
<p>With ${memoryName(LITTLE)}, more cores share the same small memory, and the disk does not get faster. From 1 core to ${CORES}, ${gainsText(LITTLE)}.${at("wcol", CORES, LITTLE).seconds! > at("wcol", 4, LITTLE).seconds! ? ` WCOL was no faster on ${CORES} cores than on 4.` : ""}</p>
</div>
</figure>
<details>
<summary>The numbers in a table</summary>
<p>Total time, and how many times faster that is than the same engine on 1 core with as much memory:</p>
${table(
  ["Cores", "Memory", ...ENGINES.map((engine) => NAME[engine])],
  [PLENTY, LITTLE].flatMap((memoryMib) => wcol.filter((cell) => cell.memoryMib === memoryMib)).map(({ threads, memoryMib }) => [threadsName(threads), memoryName(memoryMib), ...ENGINES.map((engine) => at(engine, threads, memoryMib)).map((cell) => `${resultText(cell)} (${gainOf(cell).toFixed(2)}×)`)]),
)}
</details>`,
    },
    {
      id: "memory",
      title: "More memory",
      body: `<figure>
<div class="panels">
${linePanel(threadsName(CORES), atCores, byMemory, totalTime)}
<p>With ${memoryName(PLENTY)} most queries run in memory. With less, the ones that group many different values have to write to disk, and that costs DuckDB and ClickHouse more time than WCOL.</p>
</div>
<figcaption>Total time for the 43 queries. Lower is faster, and each line on the scale is twice the time of the line below it. Point at a chart, or tap it, for the exact numbers.</figcaption>
</figure>
<details>
<summary>The numbers in a table</summary>
<p>Total time, or how many of the 43 queries the engine finished:</p>
${byConfiguration(resultText)}
</details>`,
      parts: [
        {
          id: "little-memory",
          title: "Little memory",
          body: `<figure>
<div class="panels">
${finishedPanels.join("\n")}
<p>With 256 MiB on one core, WCOL finished ${at("wcol", 1, 256).seconds === null ? `${at("wcol", 1, 256).finished} of the` : "all"} 43 queries, DuckDB ${at("duckdb", 1, 256).finished} and ClickHouse ${at("clickhouse", 1, 256).finished}. ClickHouse is a server, and the server alone takes most of that memory. In the other configurations all three finished every query.</p>
</div>
<figcaption>Each block is a query, from Q0 to Q42. An empty block is one the engine did not finish.</figcaption>
</figure>
<details>
<summary>Which queries failed, and why</summary>
${failuresTable}
</details>`,
        },
        {
          id: "least-memory",
          title: `All of ClickBench in ${tightest.limitMb} MB`,
          body: `<p>This is WCOL on the same machine and the same 14.8 GB file, with one thread. We held each query's whole process, the file cache included, to ${tightest.limitMb} MB. It answered all 43 queries in ${(tightest.seconds / 60).toFixed(0)} minutes, and every answer was right.</p>
${table(
  ["Memory limit", "All 43 queries", "Slowest query", "Written to disk, all 43"],
  lowMemory.map(({ limitMb, seconds, slowest, writtenGb }) => [`${limitMb} MB`, `${seconds.toFixed(0)} s`, `${slowest.toFixed(0)} s`, `${writtenGb.toFixed(1)} GB`]),
)}
<p>DuckDB 2.0.1 finished 19 of the 43 in ${tightest.limitMb} MB, and WCOL v0.2.4 all of them, on GitHub's machines with one thread each. DuckDB ran out of memory on the other 24 with each of <a href="${GITHUB}/blob/v0.2.4/docs/results/low-memory-duckdb-2.0.1.csv">the six memory settings we tried</a>.</p>
<p>What does not fit in memory goes to the disk, so it needs a fast one. <a href="${MAIN}/docs/benchmarks.md#in-96-mb-of-memory">How we ran it, and every query's time</a>.</p>`,
        },
        {
          id: "engines-in-96-mb",
          title: "21 engines in 96 MB",
          body: `<p>On 1 January 2027 we gave 21 engines the same 43 queries over the same file, each engine held to 96 MB with one worker thread. WCOL finished all 43. None of the 20 other engines we tried did.</p>
${table(
  ["Engine", "Version", "Finished, of 43"],
  inLittleMemory.map(({ name, version, finished }) => [name, version, String(finished)]),
)}
<p>iceblood came closest. It fails only Q5 and Q9, which both use <code>COUNT(DISTINCT …)</code>. Written as plain groupings, both finish in 96 MB, with the same answers as WCOL's.</p>
<p>The counts say how many queries finished, and not how fast. Almost all of these engines are made for more memory than this. We tried most of them with several limits of their own, and a query counts if any of those finished it, so other settings could finish more. DuckDB finished 19 in our earlier test, above. CedarDB did not start with so little memory.</p>
<p>We did not try every engine. PostgreSQL, MySQL and CockroachDB finish all 43 in ClickBench's published results, from tables that they load first, but we have not run them in 96 MB.</p>
<p><a href="${MAIN}/docs/benchmarks.md#21-engines-in-96-mb">How we ran it</a>, and <a href="${MAIN}/docs/results/engines-in-96mb.csv">every run in one CSV file</a>.</p>`,
        },
        {
          id: "queries-by-memory",
          title: "Every query by memory",
          body: `<figure>
<div class="panels">
${[...heat.map(heatPanel), heatScale].join("\n")}
</div>
<figcaption>Each block is a query on ${threadsName(CORES)}, from Q0 to Q42. The stronger its colour, the longer it took.</figcaption>
</figure>
<p>With ${memoryName(heatLimits[0]!)} instead of ${memoryName(heatLimits.at(-1)!)}, ${slowed[0]} of WCOL's 43 queries took more than twice as long, ${slowed[1]} of DuckDB's and ${slowed[2]} of ClickHouse's.</p>
<details>
<summary>The numbers in a table</summary>
${heatTable}
</details>`,
        },
        {
          id: "memory-used",
          title: "Memory and disk used",
          body: `<figure>
<div class="panels">
${linePanel("Memory, GiB", atCores, byMemory, peakMemory)}
${linePanel("Written to disk, GiB", atCores, byMemory, written)}
</div>
<figcaption>The most memory that an engine used at one time for any of the queries, and the most that any of them wrote to disk, on ${threadsName(CORES)}. Memory is the engine's own, without the file cache.</figcaption>
</figure>
<p>What does not fit in memory is written to disk. With 4 GiB, the most that one query wrote was ${writtenAt("duckdb")} for DuckDB, ${writtenAt("clickhouse")} for ClickHouse and ${writtenAt("wcol")} for WCOL. We set ClickHouse to start writing at half of the memory it was told to use, so it uses less memory and writes sooner.</p>
<details>
<summary>The numbers in a table</summary>
<p>Memory:</p>
${byConfiguration((cell) => sizeText(cell.peakMemoryMib))}
<p>Written to disk:</p>
${byConfiguration((cell) => sizeText(cell.writtenMib))}
</details>`,
        },
      ],
    },
    {
      id: "method",
      title: "How we measured",
      body: `<p>This is how we ran the engines on one machine. How we ran WCOL against DuckDB 2.0.1 is <a href="#duckdb">beside its results</a>.</p>
<ul>
<li>The machine: ${machine} of memory.</li>
<li>DuckDB is ${versionOf(cells, "duckdb")} and ClickHouse is ${versionOf(cells, "clickhouse")}.</li>
<li>Each engine ran one thread a core, or two with 12 threads, and had no swap. The memory limit is a hard one, and it covers the engine's file cache too. We told each engine to use ${budgets(cells)}.</li>
<li>Each query ran three times, the first with the file out of the cache. We show the faster of the second and third. A run was stopped after 300 seconds.</li>
<li>We ran one query in every configuration on every engine, in an order drawn at random, and then the next query. So a change in the machine touches them all alike. The configurations with 32 GiB and 1, 2, 4 or 12 threads ran the same way, right after the rest. Before and after them we ran eight queries with 32 GiB on 6 cores again, and each engine's total came out within 2% of the first.</li>
<li>Queries that write to disk vary the most. We ran DuckDB's seven again at the end, on 2 cores with 2 GiB: their total came out 2% lower, but single queries moved by up to 48%. WCOL's hot total on 6 cores with 2 GiB is even higher than its cold one, ${at("wcol", CORES, LITTLE).seconds!.toFixed(0)} against ${at("wcol", CORES, LITTLE).coldSeconds!.toFixed(0)} seconds.</li>
<li>WCOL's times count opening the file and reading its footer, some 7 to 11&nbsp;ms a query, as the other engines' times do. The numbers we showed here first left it out for WCOL.</li>
<li>We checked the answers against a stored set of DuckDB's. WCOL's all matched. ClickHouse's answer to Q3 is wrong, because its sum overflows, and its time still counts here. Q24 is checked for WCOL only: it sorts by a column it does not return, so we cannot tell a tie in another order from a mistake.</li>
</ul>
<p>See <a href="${MAIN}/docs/results/scaling-grid.csv">every measurement in one CSV file</a> and <a href="${METHOD}">the full method</a>.</p>`,
      parts: [
        {
          id: "run-it",
          title: "Run it yourself",
          body: `<p>In a copy of the repository, with Rust, Node and the DuckDB command line installed, after <code>npm ci</code>:</p>
${snippet(`curl -O https://datasets.clickhouse.com/hits_compatible/hits.parquet
RUNS=5 THREADS=4 BUDGET_GIB=12 KILL_GIB=13 npx tsx scripts/native-vs-duckdb.ts hits.parquet`)}`,
        },
      ],
    },
  ];

  return `<link rel="stylesheet" href="/benchmarks.css">
${contents("On this page", sections.map(entryOf))}
<h1>Benchmarks</h1>
<p>ClickBench is 43 analytical queries over a table of 100 million page views, in a single 14.8 GB Parquet file. <a href="#clickbench">The first results</a> are ClickBench's own. All the others are from our own runs.</p>

${sections.map((section) => sectionHtml(section, 2)).join("\n\n")}`;
}
