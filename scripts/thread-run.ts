/**
 * The turns of a run on threads, as the site's page on them has them, from what `recording.rs` wrote:
 *
 *   WCOL_RECORD=run.log wcol data/hits_subset_500k.parquet "<query>" --threads 4 --memory 67108864
 *   npx tsx scripts/thread-run.ts run.log
 *
 * It prints the `turns` and the `reads` of `site/walkthroughs/threads-run.ts`.
 */

import fs from "node:fs";

const KINDS = ["Scan", "Reducer", "Finaliser"] as const;
const lines = fs.readFileSync(process.argv[2]!, "utf8").trim().split("\n").map((line) => {
  const [micros, thread, what, at, more = ""] = line.split(" ");
  return { time: Math.round(Number(micros)), thread: thread!, what: what!, at: Number(at), more };
});

const tiers = lines.filter(({ what }) => what === "task").map(({ more }) => Number(more));
const names = tiers.map((tier, at) => (KINDS[tier] === "Finaliser" ? "Finaliser" : `${KINDS[tier]} ${tiers.slice(0, at + 1).filter((other) => other === tier).length}`));

/** Reads that each task waits for. */
const out = tiers.map(() => 0);
/** When each thread began what it does. */
const began = new Map<string, number>();
type Line = { readonly from: number; readonly text: string };
const turns: Line[] = [];
const reads: Line[] = [];
for (const { time, thread, what, at, more } of lines) {
  const from = began.get(thread) ?? 0;
  if (what === "ask") out[at]! += 1;
  if (what === "start" || what === "read") began.set(thread, time);
  if (what === "stop" || what === "freed") {
    const stop = what === "freed" ? "done" : more === "Output" ? "room" : out[at]! > 0 ? "file" : "input";
    turns.push({ from, text: `{ thread: ${thread.slice(1)}, task: "${names[at]}", from: ${from}, to: ${time}, stop: "${stop}" },` });
  }
  if (what === "landed") {
    out[at]! -= 1;
    reads.push({ from, text: `{ task: "${names[at]}", from: ${from}, to: ${time} },` });
  }
}
const print = (list: readonly Line[]) => console.log([...list].sort((a, b) => a.from - b.from).map(({ text }) => `    ${text}`).join("\n"));
print(turns);
console.log();
print(reads);
