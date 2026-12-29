/** What the oracle reads of a query's text: whether its own ORDER BY orders its rows. */
import { strict as assert } from "node:assert";
import { it } from "node:test";
import { oracleFor, withTieBreak } from "../scripts/clickbench-oracle.ts";

const ordered = (sql: string): boolean => {
  const oracle = oracleFor(sql);
  return oracle.kind === "answer" && oracle.ordered;
};

it("marks a query as ordered by its own ORDER BY, on its own columns", () => {
  for (const sql of [
    "SELECT id, g FROM hits ORDER BY g DESC NULLS LAST, 1",
    "SELECT 1 AS x UNION ALL SELECT 2.5 ORDER BY x",
    "WITH w AS (SELECT id FROM hits) SELECT g FROM hits ORDER BY g",
    "WITH w AS (SELECT id FROM hits ORDER BY id LIMIT 3) SELECT o.g FROM w o ORDER BY o.g",
    "SELECT id, ROW_NUMBER() OVER (ORDER BY g) AS r FROM hits ORDER BY id",
    "SELECT DISTINCT g FROM hits ORDER BY g",
    "SELECT * FROM hits ORDER BY id",
    "(SELECT id FROM hits ORDER BY g LIMIT 2) UNION ALL (SELECT 1) ORDER BY id",
    "SELECT ' order by ' AS s, id FROM hits ORDER BY id",
    // Rows tied on both are alike, so the first key need not be a column of theirs.
    "SELECT g, MAX(n) AS m FROM hits GROUP BY g ORDER BY COUNT(*) DESC, m, 1",
  ]) assert.equal(ordered(sql), true, sql);
  for (const sql of [
    "SELECT id FROM hits",
    "SELECT g FROM hits ORDER BY id",
    "SELECT g, n FROM hits ORDER BY id, g",
    "PIVOT (SELECT g, b FROM hits) ON b USING COUNT(*) ORDER BY g",
    "WITH w AS (SELECT id FROM hits) SELECT g FROM hits ORDER BY id",
    "WITH w AS (SELECT id FROM hits ORDER BY id LIMIT 3) SELECT id FROM w",
    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM hits",
    "SELECT * EXCLUDE (id) FROM hits ORDER BY id",
    "SELECT ' order by id' AS id FROM hits",
  ]) assert.equal(ordered(sql), false, sql);
});

it("breaks the ties of the outer ORDER BY alone", () => {
  for (const [sql, broken] of [
    ["SELECT id, f(a, b) FROM t ORDER BY id LIMIT 2", "SELECT id, f(a, b) FROM t ORDER BY id, 1, 2 LIMIT 2"],
    ["VALUES (1, 'x'), (2, 'y'), (3, 'z') ORDER BY 1 LIMIT 2", "VALUES (1, 'x'), (2, 'y'), (3, 'z') ORDER BY 1, 1, 2 LIMIT 2"],
    ["SELECT id FROM (SELECT id FROM t ORDER BY id LIMIT 5) ORDER BY id", undefined],
    ["SELECT id FROM t ORDER BY id", undefined],
  ] as const) assert.equal(withTieBreak(sql), broken ?? sql);
});
