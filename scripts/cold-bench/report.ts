/**
 * The cold bench's report from a run's output directory (`.github/workflows/cold-bench.yml`):
 * `summary.md`, and every measure as `tries.csv`, `startup.csv` and `queries.json`, beside the
 * raw files it reads. Each system's result file (`<system>.json`, from `../clickbench-entry/result.ts`)
 * must be there; its other files are as `engine.sh` wrote them.
 *
 *   npx tsx scripts/cold-bench/report.ts <out dir> <title>
 */
import fs from "node:fs";
import path from "node:path";
import type { Result } from "../clickbench-entry/clickbench.ts";
import { parseTries, queriesJson, startupCsv, summary, triesCsv, type Answer, type Report, type Split, type Startup, type System } from "./cold.ts";

/** The systems in the order the workflow runs them. */
const SYSTEMS = ["wcol", "duckdb-parquet", "clickhouse-parquet", "polars", "datafusion"];

const [dir, title] = process.argv.slice(2);
if (dir === undefined || title === undefined) {
  console.error("usage: report.ts <out dir> <title>");
  process.exit(2);
}
const file = (name: string) => path.join(dir, name);
const read = (name: string) => (fs.existsSync(file(name)) ? fs.readFileSync(file(name), "utf8") : "");
const jsonLines = <T>(name: string): T[] =>
  read(name)
    .split("\n")
    .filter((line) => line.trim().length > 0)
    .map((line) => JSON.parse(line) as T);
const pairs = (name: string): [string, string][] =>
  read(name)
    .split("\n")
    .flatMap((line) => {
      const at = line.indexOf(": ");
      return at > 0 ? [[line.slice(0, at), line.slice(at + 2)] as [string, string]] : [];
    });

const systems: System[] = SYSTEMS.filter((name) => fs.existsSync(file(`${name}.json`))).map((name) => ({
  name,
  result: JSON.parse(read(`${name}.json`)) as Result,
  tries: parseTries(read(`${name}.result.csv`), read(`${name}.tries.csv`)),
  startup: jsonLines<Startup>(`${name}.startup.jsonl`),
}));
const report: Report = {
  title,
  machine: pairs("machine.txt"),
  versions: pairs("versions.txt"),
  systems,
  settings: Object.fromEntries(systems.map((system) => [system.name, read(`${system.name}.settings.txt`)])),
  split: jsonLines<Split>("wcol-split.jsonl"),
  answers: jsonLines<Answer>("answers.jsonl"),
};

const markdown = summary(report);
fs.writeFileSync(file("summary.md"), markdown);
fs.writeFileSync(file("tries.csv"), triesCsv(systems));
fs.writeFileSync(file("startup.csv"), startupCsv(systems));
fs.writeFileSync(file("queries.json"), JSON.stringify(queriesJson(report), null, 1) + "\n");
console.log(markdown);
