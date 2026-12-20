/**
 * The result file of a ClickBench benchmark log, as ClickBench's sink builds it.
 *
 *   npx tsx scripts/clickbench-entry/result.ts <log> <machine> > <machine>.json
 *
 * Fails, as ClickBench drops the run, if the log is not of a good run.
 */
import fs from "node:fs";
import { formatResult, resultFromLog } from "./clickbench.ts";

const [log, machine] = process.argv.slice(2);
if (log === undefined || machine === undefined) {
  console.error("usage: result.ts <log> <machine>");
  process.exit(2);
}
const date = new Date().toISOString().slice(0, 10);
process.stdout.write(formatResult(resultFromLog(fs.readFileSync(log, "utf8"), machine, date)));
