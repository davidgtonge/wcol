/**
 * ClickBench's hot and cold scores of result files compared with each other, as its page
 * computes them, with each system's totals and each query's hot times, as Markdown.
 *
 *   npx tsx scripts/clickbench-entry/scores.ts <result.json>...
 */
import fs from "node:fs";
import { QUERIES, score, timeOf, total, tries, type Result } from "./clickbench.ts";

const files = process.argv.slice(2);
if (files.length === 0) {
  console.error("usage: scores.ts <result.json>...");
  process.exit(2);
}
const results = files.map((file) => JSON.parse(fs.readFileSync(file, "utf8")) as Result);
const [hot, cold] = [score(results, "hot"), score(results, "cold")];
const fixed = (value: number | null, digits: number) => (value === null ? "" : value.toFixed(digits));
const sum = (result: Result, metric: "hot" | "cold") => {
  const { seconds, missing } = total(result, metric);
  return `${seconds.toFixed(2)}${missing > 0 ? ` (${missing} missing)` : ""}`;
};

const lines = [
  "| System | Machine | Hot score | Cold score | Hot total, s | Cold total, s | Startup, s |",
  "|---|---|--:|--:|--:|--:|--:|",
  ...results.map(
    (result, at) =>
      `| ${result.system} | ${result.machine} | ${fixed(hot[at]!, 3)} | ${fixed(cold[at]!, 3)} | ${sum(result, "hot")} | ` +
      `${sum(result, "cold")} | ${fixed(result.startup_time, 3)} |`,
  ),
  "",
  "Each query's hot time (the faster of tries 2 and 3), in seconds:",
  "",
  `| Query | ${results.map((result) => result.system).join(" | ")} |`,
  `|---|${results.map(() => "--:").join("|")}|`,
  ...Array.from(
    { length: QUERIES },
    (_, query) => `| Q${query} | ${results.map((result) => fixed(timeOf(tries(result, query), "hot"), 3)).join(" | ")} |`,
  ),
];
console.log(lines.join("\n"));
