// LAB: ClickBench's queries, a line each, as native_bench reads them.
import { catalogQueries } from "../clickbench-catalog.ts";
import { ROOT } from "../harness.ts";
for (const { name, sql } of catalogQueries(ROOT)) console.log(JSON.stringify({ name, sql }));
