/**
 * Every chart and the report, from the recorded results alone (docs/matrix.md):
 *
 *   npm run matrix:report        # node scripts/matrix/report.ts [results dir] [out dir]
 *
 * Reads every `*.jsonl` in `benchmarks/results` (not its subdirectories: earlier and lab runs kept
 * out of the report), checks each record (`schema.ts`), and writes
 * `benchmarks/charts/<section>/*.svg` and `benchmarks/README.md`: a section a machine the matrix
 * ran on, and one for each imported run, with `<section>.md` beside the results as its notes if
 * there is one (what the records cannot say). Nothing is rerun, and the
 * same results give the same files byte for byte.
 */
import fs from "node:fs";
import path from "node:path";
import { ROOT } from "../harness.ts";
import { byCpu, CHARTS, cpuLabel } from "./charts.ts";
import { hotMs, parseResults, QUERIES, type Result, type Status } from "./schema.ts";
import { pointsOf, speedups, type Point } from "./summary.ts";
import { bytes, ENGINE_ORDER, seconds } from "./svg.ts";

const resultsDir = path.resolve(process.argv[2] ?? path.join(ROOT, "benchmarks/results"));
const outDir = path.resolve(process.argv[3] ?? path.join(ROOT, "benchmarks"));

const results: Result[] = fs
  .readdirSync(resultsDir)
  .filter((name) => name.endsWith(".jsonl"))
  .sort()
  .flatMap((name) => parseResults(fs.readFileSync(path.join(resultsDir, name), "utf8"), name));
const points = pointsOf(results);

/** A section's points: a machine the matrix ran on and one dataset; an imported run on its own
 * (its runners' CPUs differ from job to job, and its method from the matrix's). */
const sectionOf = (point: Point) => {
  const source = point.records[0]!.source;
  return source.kind === "import" ? `ci-${point.run.replace(/^ci-/, "")}` : `${point.host}-${point.dataset}`;
};
const sections = [...new Set(points.map(sectionOf))].sort((a, b) => (a.startsWith("ci-") === b.startsWith("ci-") ? (a < b ? -1 : 1) : a.startsWith("ci-") ? 1 : -1));

const chartsDir = path.join(outDir, "charts");
fs.rmSync(chartsDir, { recursive: true, force: true });

const IMPORTED = "## Imported GitHub Actions runs";
const IMPORTED_NOTE = [
  "Earlier benchmark runs on GitHub's shared 4 vCPU runners, imported as recorded (`scripts/matrix/import.ts`). None had a hard",
  "limit: memory is each engine's own budget, or its default. Each run is shown on its own: a runner's CPU model differs from job",
  "to job, so times compare only within a run, between engines that ran in the same job.",
].join("\n");

const FAILURES: readonly Status[] = ["planning_refusal", "out_of_memory", "timeout", "unsupported", "incorrect_answer", "execution_failure", "not_run"];
const cell = (text: string) => text.replaceAll("|", "\\|");

function table(group: readonly Point[]): string[] {
  const hot = new Map(speedups(group, "hot").map((speedup) => [`${speedup.wcol.series}#${speedup.other.series}#${speedup.wcol.vcpus}#${speedup.wcol.memory_bytes}#${speedup.wcol.run}`, speedup]));
  // With more than one WCOL series, each speedup names the one it is over.
  const several = new Set(group.filter((point) => point.engine === "wcol").map((point) => point.series)).size > 1;
  const rows = group.map((point) => {
    const failures = FAILURES.flatMap((status) => (point.statuses[status] ? [`${point.statuses[status]} ${status.replaceAll("_", " ")}`] : [])).join(", ");
    const versus =
      point.engine === "wcol"
        ? ""
        : [...hot.values()]
            .filter((speedup) => speedup.other === point)
            .map((speedup) => `${several ? `${speedup.wcol.label.replace(/^WCOL /, "")}: ` : ""}${speedup.geomean.toFixed(2)}×${speedup.full ? "" : ` (${speedup.queries} common)`}`)
            .join(", ");
    const memory = point.memory_bytes === null ? "none" : `${bytes(point.memory_bytes)}${point.enforced ? "" : " budget"}`;
    const peak = point.peak_anon_bytes ?? point.peak_rss_bytes;
    return [
      point.arch,
      point.cpu_model.replace(/ \d+-Core Processor$/, ""),
      cpuLabel(point),
      memory,
      point.label,
      `${point.ran}/${QUERIES}${point.verified < point.ran ? ` (${point.verified} verified)` : ""}`,
      point.hot_total_ms === null ? "" : seconds(point.hot_total_ms),
      point.cold_total_ms === null ? "" : seconds(point.cold_total_ms),
      point.startup_ms === null ? "" : `${point.startup_ms.toFixed(0)} ms`,
      peak === null ? "" : bytes(peak),
      point.spill_peak_bytes === null ? "" : bytes(point.spill_peak_bytes),
      versus,
      failures + (point.disturbed > 0 ? `${failures ? "; " : ""}${point.disturbed} disturbed` : ""),
    ].map(cell);
  });
  return [
    "| Arch | CPU | CPUs | Memory | Engine | Completed | Total hot | Total cold | Startup | Peak memory | Peak spill | WCOL speedup (hot) | Not completed |",
    "|---|---|---|---|---|--:|--:|--:|--:|--:|--:|--:|---|",
    ...rows.map((row) => `| ${row.join(" | ")} |`),
  ];
}

/** Series labels in engine order. */
const labelsOf = (points: readonly Point[]) =>
  [...new Set([...points].sort((a, b) => ENGINE_ORDER.indexOf(a.engine) - ENGINE_ORDER.indexOf(b.engine) || (a.label < b.label ? -1 : 1)).map((point) => point.label))];

/** At a glance, where CPUs vary as well as memory: a row a memory, a column a CPU configuration,
 * and in each cell every series' total hot time where all 43 ran, else how many did. */
function grid(cpus: readonly [string, Point[]][]): string[] {
  const points = cpus.flatMap(([, group]) => group);
  const memories = [...new Set(points.map((point) => point.memory_bytes!))].sort((a, b) => b - a);
  const labels = labelsOf(points);
  const cellOf = (point: Point | undefined) =>
    point === undefined
      ? "–"
      : point.measured < QUERIES
        ? `${point.measured}/${QUERIES} measured`
        : point.complete && point.hot_total_ms !== null
          ? (point.hot_total_ms / 1000).toFixed(1)
          : `${point.ran}/${QUERIES}`;
  return [
    `**At a glance**: the total hot time in seconds where all 43 queries ran within the memory ${points[0]!.enforced ? "limit" : "budget"}, else how many ran.`,
    `Each cell is ${labels.join(" / ")}.`,
    "",
    `| Memory | ${cpus.map(([cpu]) => cpu).join(" | ")} |`,
    `|---|${cpus.map(() => "--:").join("|")}|`,
    ...memories.map((memory) => {
      const cells = cpus.map(([, group]) => {
        const here = group.filter((point) => point.memory_bytes === memory);
        return here.length === 0 ? "" : labels.map((label) => cellOf(here.find((point) => point.label === label))).join(" / ");
      });
      return `| ${bytes(memory)} | ${cells.map(cell).join(" | ")} |`;
    }),
    "",
  ];
}

/** At a glance: for each CPU configuration measured at two or more memories, each engine's
 * queries completed at each memory, and its total hot time where all 43 ran. */
function glance(cpus: readonly [string, Point[]][]): string[] {
  return cpus.flatMap(([cpu, points]) => {
    const memories = [...new Set(points.map((point) => point.memory_bytes!))].sort((a, b) => a - b);
    if (memories.length < 2) return [];
    const series = labelsOf(points);
    const cellOf = (point: Point | undefined) =>
      point === undefined
        ? ""
        : point.measured < QUERIES
          ? `${point.measured}/${QUERIES} measured`
          : point.complete && point.hot_total_ms !== null
            ? `**43**, ${seconds(point.hot_total_ms)}`
            : `${point.ran}/${QUERIES}`;
    return [
      `**At a glance, ${cpu}**: queries that ran within each memory ${points[0]!.enforced ? "limit" : "budget"}, and the total hot time where all 43 did.`,
      "",
      `| Engine | ${memories.map(bytes).join(" | ")} |`,
      `|---|${memories.map(() => "--:").join("|")}|`,
      ...series.map((label) => `| ${label} | ${memories.map((memory) => cellOf(points.find((point) => point.label === label && point.memory_bytes === memory))).join(" | ")} |`),
      "",
    ];
  });
}

/** The engine's own spill counters (schema 2), for each query that wrote spill runs: how much it
 * wrote and read back for its time, and how often a partition read back split again. */
function spillCounters(group: readonly Point[]): string[] {
  const rows = group
    .flatMap((point) => {
      const memory = point.memory_bytes;
      return memory === null ? [] : point.records.flatMap((record) => ((record.engine_spill_written_bytes ?? 0) > 0 ? [{ point, memory, record, written: record.engine_spill_written_bytes ?? 0 }] : []));
    })
    .sort((a, b) => a.point.label.localeCompare(b.point.label) || (a.point.vcpus ?? 0) - (b.point.vcpus ?? 0) || a.memory - b.memory || a.record.query - b.record.query);
  if (rows.length === 0) return [];
  return [
    "**Spill amplification**: the engine's own spill counters, from one more run of each query that ran in the same limits",
    "(bytes its reducers spilled and read back, blocks kept in memory included; runs written; and partitions that filled the table",
    "when read back and split again). The spill directory's peak is the most it held on disk at once.",
    "",
    // A grid of configurations spills in many of them: the rows fold away.
    `<details><summary>Each query that spilled, at each configuration (${rows.length})</summary>`,
    "",
    "| Engine | CPUs | Memory | Query | Hot | Spilled | Read back | Runs | Splits | Spill directory peak |",
    "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|",
    ...rows.map(({ point, memory, record, written }) => {
      const hot = hotMs(record);
      return `| ${[
        point.label,
        cpuLabel(point),
        bytes(memory),
        `Q${record.query}`,
        hot === null ? "" : seconds(hot),
        bytes(written),
        bytes(record.engine_spill_read_bytes ?? 0),
        String(record.engine_spill_runs ?? ""),
        String(record.engine_spill_splits ?? ""),
        record.spill_peak_bytes === null ? "" : bytes(record.spill_peak_bytes),
      ]
        .map(cell)
        .join(" | ")} |`;
    }),
    "",
    "</details>",
    "",
  ];
}

const notesOf = (section: string): string[] => {
  const file = path.join(resultsDir, `${section}.md`);
  return fs.existsSync(file) ? [fs.readFileSync(file, "utf8").trim(), ""] : [];
};

const body: string[] = [];
for (const section of sections) {
  const group = points.filter((point) => sectionOf(point) === section);
  const dir = path.join(chartsDir, section);
  const configs = byCpu(group.filter((point) => point.memory_bytes !== null && point.vcpus !== null));
  const charts = CHARTS.flatMap((chart) => {
    const made = chart(group);
    return made === null ? [] : [made];
  });
  fs.mkdirSync(dir, { recursive: true });
  for (const chart of charts) fs.writeFileSync(path.join(dir, `${chart.name}.svg`), chart.svg);
  const methods = [...new Set(group.map((point) => point.methodology.notes))].sort();
  const source = group[0]!.records[0]!.source;
  const cpus = [...new Set(group.map((point) => `${point.arch}: ${point.cpu_model}`))].sort().join("; ");
  if (source.kind === "import" && !body.includes(IMPORTED)) body.push(IMPORTED, "", IMPORTED_NOTE, "");
  body.push(
    source.kind === "import"
      ? `### [${source.workflow} ${section.replace(/^ci-/, "")}](${source.url.replace(/\/job\/\d+$/, "")})`
      : `## ${group[0]!.host}, ${group[0]!.dataset}`,
    "",
    `${cpus}.`,
    "",
    ...(configs.length > 1 ? grid(configs) : glance(configs)),
    ...notesOf(section),
    ...methods.map((method) => `- ${method}`),
    "",
    ...charts.map((chart) => `![${chart.title}](charts/${section}/${chart.name}.svg)\n`),
    ...table(group),
    "",
    ...spillCounters(group),
  );
}

const counts = new Map<string, number>();
for (const result of results) counts.set(result.status, (counts.get(result.status) ?? 0) + 1);
const markdown = [
  "# Resource matrix",
  "",
  "<!-- Generated by `npm run matrix:report` from benchmarks/results/*.jsonl; edit the generator, not this file. -->",
  "",
  "How WCOL's time and completion change with CPUs and memory, against DuckDB and ClickHouse on the same machine, under the same",
  "limits. Every chart and table below is drawn from the recorded results only; how they were measured is in",
  "[docs/matrix.md](../docs/matrix.md). Memory is a hard cgroup limit where marked so (filled markers), and otherwise only the",
  "engine's own budget, which is not a limit (hollow markers, `budget`).",
  "",
  `${results.length} records from ${new Set(results.map((result) => result.run)).size} runs: ${[...counts].sort().map(([status, n]) => `${n} ${status.replaceAll("_", " ")}`).join(", ")}.`,
  "",
  "Columns: *Completed* counts queries that gave an answer within the limits (and how many answers were checked and found to match",
  "DuckDB's reference; an answer that differs is listed under *Not completed* as an incorrect answer, its time still counted, since",
  "another engine's ClickBench query text can differ in meaning). Totals sum those queries only, so a total over fewer than 43 is",
  "not comparable. *Peak memory* is the most anonymous memory (heap; page cache excluded) any one query's cgroup held where",
  "the matrix measured it, else the process's resident peak. *Peak spill* is the largest any one query's spill directory grew.",
  "*WCOL speedup* is the geometric mean of the other engine's time over WCOL's, each plus 10 ms, over the queries both ran.",
  "",
  ...body,
].join("\n");
fs.writeFileSync(path.join(outDir, "README.md"), markdown);
console.log(`${results.length} records, ${points.length} points, ${sections.length} sections: ${path.relative(ROOT, path.join(outDir, "README.md"))}`);
