/**
 * Check whether any GitHub lab/experiment PRs are not yet referenced in
 * docs/diary/experiments/*.md or docs/diary/decisions/*.md.
 *
 *   npm run sync:diary
 */

import fs from "node:fs";
import path from "node:path";
import { execSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const DIARY_DIRS = [
  path.join(ROOT, "docs/diary/experiments"),
  path.join(ROOT, "docs/diary/decisions"),
];
const LAB_RE = /^(Lab|Experiment)\b|not for merge|-lab$|^exp-|^staged-agg$|^partition-rebuild$|^reducer-stage$|^reducer-raw-ingest$|^table-grow$|^spill-lz4$/i;

type PrRow = { number: number; title: string; state: string; headRefName: string };

const referenced = new Set<number>();
for (const dir of DIARY_DIRS) {
  if (!fs.existsSync(dir)) continue;
  for (const name of fs.readdirSync(dir).filter((f) => f.endsWith(".md"))) {
    const text = fs.readFileSync(path.join(dir, name), "utf8");
    for (const m of text.matchAll(/github\.com\/davidgtonge\/wcol\/pull\/(\d+)/g)) {
      referenced.add(Number(m[1]));
    }
  }
}

const raw = execSync(
  "gh pr list --repo davidgtonge/wcol --state all -L 200 --json number,title,state,headRefName",
  { encoding: "utf8", maxBuffer: 10 * 1024 * 1024 },
);
const prs = JSON.parse(raw) as PrRow[];
const missing = prs.filter(
  (p) => (LAB_RE.test(p.title) || LAB_RE.test(p.headRefName)) && !referenced.has(p.number),
);

console.log(`Referenced PRs in docs/diary/{decisions,experiments}/: ${referenced.size}`);
if (missing.length === 0) {
  console.log("All lab/experiment PRs are covered.");
} else {
  console.log(`Unindexed lab/experiment PRs (${missing.length}):`);
  for (const p of missing) {
    console.log(`  #${p.number} [${p.state}] (${p.headRefName}) ${p.title}`);
  }
}
