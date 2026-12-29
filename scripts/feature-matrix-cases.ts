/**
 * The feature matrix's cases, and what DuckDB is asked for each: the SQL it runs, and how the test
 * compares its answer. `feature-matrix-answers.ts` writes the answers so, and a test holds the
 * file to it.
 */
import fs from "node:fs";
import path from "node:path";
import { oracleFor, withTieBreak } from "./clickbench-oracle.ts";
import { ROOT } from "./harness.ts";

export type Case = {
  id: string;
  /** The file of its one table, `hits`, where `tables` names none. */
  file?: string;
  /** Its tables' files, by name. */
  tables?: Record<string, string[]>;
  sql: string;
  /** DuckDB's own spelling, run as written. */
  duckdb?: string;
  /** "count": only the row count is checked (an unordered LIMIT has many right answers). */
  check?: "count";
  /** Whether it is a randomized ClickBench query. */
  randomized: boolean;
};

/** How an answer is compared, as `answers.jsonl` marks it: a mark that is not set is left out. */
export type Marks = {
  ordered?: true;
  /** The output columns that are WCOL's estimates. */
  estimates?: readonly number[];
  check?: "count";
};

export const FEATURES = path.join(ROOT, "tests/fixtures/features");

/** The JSON lines of the matrix's file `name`. */
export const lines = (name: string): unknown[] =>
  fs
    .readFileSync(path.join(FEATURES, name), "utf8")
    .split("\n")
    .filter((line) => line.length > 0)
    .map((line) => JSON.parse(line) as unknown);

/** Every case: the matrix's own, then the randomized ClickBench queries. */
export function cases(): Case[] {
  const read = (name: string, randomized: boolean) =>
    lines(name).map((c) => ({ ...(c as Omit<Case, "randomized">), randomized }));
  return [...read("cases.jsonl", false), ...read("random-clickbench.jsonl", true)];
}

/** What DuckDB is asked for `c`, and its answer's marks. */
export function asked(c: Case): { sql: string; marks: Marks } {
  if (c.randomized) {
    const written = c.duckdb ?? c.sql;
    const sql = withTieBreak(written);
    return { sql, marks: sql === written ? {} : { ordered: true } };
  }
  // A grouped LIMIT without ORDER BY has no one answer (the oracle checks it by members, or
  // refuses one whose keys are not output columns): only its row count is checked.
  const oracle = (() => {
    try {
      return oracleFor(c.sql);
    } catch {
      return undefined;
    }
  })();
  const answer = oracle?.kind === "answer" ? oracle : undefined;
  const check = c.check ?? (answer ? undefined : "count");
  return {
    sql: c.duckdb ?? answer?.sql ?? c.sql,
    marks: {
      ...(answer?.ordered && { ordered: true }),
      ...(answer && answer.estimates.length > 0 && { estimates: answer.estimates }),
      ...(check && { check }),
    },
  };
}
