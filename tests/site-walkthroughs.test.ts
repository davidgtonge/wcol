/** The walkthroughs show what the engine did: here, that the parts they show fit together. */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { before, test } from "node:test";
import { ROOT } from "../scripts/harness.ts";
import { howItWorks } from "../site/pages.ts";
import { type Page, walkthroughs } from "../site/walkthroughs/index.ts";
import { readParquetBytes } from "../site/walkthroughs/parquet-bytes.ts";
import { record, type Recorded } from "../site/walkthroughs/record.ts";
import { THREAD_RUN } from "../site/walkthroughs/threads-run.ts";

const read = (file: string) => fs.readFileSync(path.join(ROOT, file));
let recorded: Recorded;
let pages: readonly Page[];
before(async () => {
  recorded = await record(read("data/hits_subset_500k.parquet"));
  pages = walkthroughs(recorded);
});

test("the plans have the shapes that the page describes", () => {
  const { footer, few, many, skip, sort } = recorded.plans;
  assert.equal(footer.kind, "footer");
  const tasks = [few, many, skip, sort].map((plan) => {
    assert.ok(plan.kind === "tasks");
    return { scans: plan.scans.length, reducers: plan.reducers > 0, read: plan.rowGroups.filter((group) => group.read).length };
  });
  assert.deepEqual(tasks, [
    { scans: 4, reducers: false, read: 5 },
    { scans: 4, reducers: true, read: 5 },
    { scans: 1, reducers: false, read: 1 },
    { scans: 4, reducers: false, read: 5 },
  ]);
  const holds17 = recorded.skipsBy.map(([least, greatest]) => least <= 17 && 17 <= greatest);
  assert.deepEqual(skip.kind === "tasks" && skip.rowGroups.map((group) => group.read), holds17);
});

test("the small file's bytes, as the page explains them, give the rows that WCOL reads", () => {
  const { bytes, rows } = recorded.small;
  const { rowGroups } = readParquetBytes(bytes);
  assert.equal(rowGroups.length, 1);
  const columns = rowGroups[0]!.map(({ pages }) => {
    const entries = pages.flatMap(({ body }) => (body.kind === "dictionary" ? body.entries.map((entry) => entry.value) : []));
    return pages.flatMap(({ body }) => (body.kind === "ids" ? body.runs.flatMap((run) => run.ids.map((id) => entries[id])) : []));
  });
  assert.deepEqual(rows.rows, columns[0]!.map((_, row) => columns.map((column) => column[row])));
});

test("the scans' counts add up to the reducers' totals, and those hold the answer", () => {
  const { scans, reducers, answer } = recorded.groupBy;
  for (const [port, { totals, sent }] of reducers.entries()) {
    const parts = scans.flatMap((scan) => scan.sent[port]!.counts);
    for (const [group, total] of totals) assert.equal(parts.filter(([name]) => name === group).reduce((sum, [, count]) => sum + count, 0), total, group);
    assert.equal(new Set(parts.map(([group]) => group)).size, totals.length);
    assert.deepEqual(sent, totals.slice(0, answer.rows.length));
  }
  const largest = reducers.flatMap(({ sent }) => sent).sort((a, b) => b[1] - a[1]).slice(0, answer.rows.length);
  assert.deepEqual(answer.rows, largest);
});

test("the recorded run waits, grows and spills, and reads back every byte it spilled", () => {
  const { events } = recorded.trace;
  const bytes = (kind: string) => events.reduce((sum, { act }) => sum + (act.kind === kind && "bytes" in act ? act.bytes : 0), 0);
  for (const kind of ["claim", "read", "send", "wait", "grow", "spill", "read back"]) assert.ok(events.some(({ act }) => act.kind === kind), kind);
  assert.equal(bytes("read back"), bytes("spill"));
});

test("the run on threads is as the page says: one thread a task, one task a thread, and every reason to stop", () => {
  const { turns, reads } = THREAD_RUN;
  for (const one of turns) {
    const meets = turns.filter((other) => other !== one && other.from < one.to && one.from < other.to);
    assert.ok(meets.every(({ thread, task }) => thread !== one.thread && task !== one.task), `${one.task} at ${one.from}`);
  }
  const tasks = new Set(turns.map(({ task }) => task));
  for (const task of tasks) assert.deepEqual(turns.filter((turn) => turn.task === task).map(({ stop }) => stop === "done").lastIndexOf(false) + 2, turns.filter((turn) => turn.task === task).length, task);
  assert.deepEqual(new Set(turns.map(({ stop }) => stop)), new Set(["file", "input", "room", "done"]));
  const scans = [...tasks].filter((task) => task.startsWith("Scan"));
  assert.ok(turns.slice(0, 4).every(({ task }) => scans.includes(task)));
  assert.equal(scans.filter((task) => reads.every((read) => read.task !== task)).length, 1);
  const full = turns.filter(({ stop }) => stop === "room");
  assert.equal(full.length, 1);
  assert.equal(new Set(turns.filter(({ task }) => task === full[0]!.task).map(({ thread }) => thread)).size, 3);
});

test("each button has a part, and each mark a button", () => {
  for (const { route, body } of pages) {
    const numbers = (pattern: RegExp) => [...body.matchAll(pattern)].map((match) => match[1]!);
    const buttons = numbers(/type="radio" name="part" value="(\d)"/g);
    assert.deepEqual(numbers(/<section data-at="(\d)">/g), buttons, route);
    for (const mark of numbers(/data-at="([^"]*)"/g).flatMap((steps) => steps.split(" ").filter(Boolean))) assert.ok(buttons.includes(mark), `${route} ${mark}`);
    assert.doesNotMatch(body, /undefined|NaN/, route);
  }
});

test("the walkthroughs are linked from How it works, and links to them lead to a page", () => {
  const routes = pages.map(({ route }) => route);
  const links = (html: string) => [...html.matchAll(/"(\/how-it-works\/[^"#]+)"/g)].map((match) => match[1]!);
  assert.deepEqual(links(howItWorks("")), routes);
  for (const link of [...pages.flatMap(({ body }) => links(body)), ...links(read("site/build.ts").toString())]) assert.ok(routes.includes(link), link);
});
