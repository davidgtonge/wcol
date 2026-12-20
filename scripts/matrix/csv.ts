/**
 * The matrix's records as one CSV, a row a record, for a spreadsheet:
 *
 *   node scripts/matrix/csv.ts results/*.jsonl > results.csv
 *
 * Lists become `;`-separated cells; the source and methodology, their JSON.
 */
import fs from "node:fs";
import { parseResults, type Result } from "./schema.ts";

const cell = (value: unknown): string => {
  const text = value === null || value === undefined ? "" : Array.isArray(value) ? value.join(";") : typeof value === "object" ? JSON.stringify(value) : String(value);
  return /[",\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
};

const results: Result[] = process.argv.slice(2).flatMap((file) => parseResults(fs.readFileSync(file, "utf8"), file));
const columns = results.length === 0 ? [] : (Object.keys(results[0]!) as (keyof Result)[]);
process.stdout.write([columns.join(","), ...results.map((result) => columns.map((column) => cell(result[column])).join(","))].join("\n") + "\n");
