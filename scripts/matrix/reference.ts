/**
 * DuckDB's reference answers for the matrix's checks (`answers.ts`), under the oracle's rules
 * (`clickbench-oracle.ts`): each oracle query's rows, run once by DuckDB's CLI over the raw
 * Parquet file and kept on disk. For full hits (`dataset` `hits`), the answers already cached
 * in `data/oracle-cache` are used first, keyed as `cf-production-jobs.ts` keys them. A members
 * oracle (Q17) names the engine's own groups, so it is run each time and never cached.
 *
 * DuckDB runs outside any measurement, capped by `memory_limit`; never on full hits on a
 * laptop (`docs/matrix.md`).
 */
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { expectedSql, type Oracle } from "../clickbench-oracle.ts";
import { parseCsv } from "./answers.ts";

/** The URL `cf-production-jobs.ts` asked DuckDB about when it filled `data/oracle-cache`. */
const REMOTE = "https://datasets.clickhouse.com/hits_compatible/hits.parquet";

export type Reference = (oracle: Oracle, ours: string[][]) => string[][];

const keyOf = (sql: string, file: string) =>
  createHash("sha256")
    .update(sql.replace(/\bFROM hits\b/i, `FROM read_parquet('${file}')`))
    .digest("hex")
    .slice(0, 24);

export function reference(options: { dataset: string; file: string; duckdb: string; cache: string; repoCache: string; memory: string }): Reference {
  fs.mkdirSync(options.cache, { recursive: true });
  const run = (sql: string): string[][] => {
    const ran = spawnSync(
      options.duckdb,
      [
        "-no-agent",
        ":memory:",
        "-c",
        `SET memory_limit='${options.memory}'; SET threads=4; CREATE VIEW hits AS SELECT * FROM read_parquet('${options.file.replaceAll("'", "''")}', binary_as_string=true)`,
        "-c",
        ".mode csv",
        "-c",
        ".headers off",
        "-c",
        ".nullvalue null",
        "-c",
        sql,
      ],
      { encoding: "utf8", maxBuffer: 256 << 20 },
    );
    if (ran.status !== 0) throw new Error(`reference DuckDB: ${ran.stderr.trim().slice(-400)}`);
    return parseCsv(ran.stdout);
  };
  return (oracle, ours) => {
    if (oracle.kind === "members") return run(expectedSql(oracle, ours));
    if (options.dataset === "hits") {
      const cached = path.join(options.repoCache, `${keyOf(oracle.sql, REMOTE)}.json`);
      if (fs.existsSync(cached)) return JSON.parse(fs.readFileSync(cached, "utf8")) as string[][];
    }
    const file = path.join(options.cache, `${keyOf(oracle.sql, options.dataset)}.json`);
    if (fs.existsSync(file)) return JSON.parse(fs.readFileSync(file, "utf8")) as string[][];
    const rows = run(oracle.sql);
    fs.writeFileSync(file, JSON.stringify(rows));
    return rows;
  };
}
