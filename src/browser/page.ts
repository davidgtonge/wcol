/** The demo page: a source, a SQL box, and the answer with its timing. */

import { createWcol, type QueryAnswer } from "./client.ts";
import { sqlHtml } from "./highlight.ts";

const MIB = 1024 * 1024;
/** Rows drawn as table rows; the rest are counted. */
const DRAWN_ROWS = 2000;
/** The file the page starts on, served beside it. */
const SAMPLE = "data/hits_subset_500k.parquet";

const wcol = createWcol();
let source: Blob | string | undefined;

function element<T extends HTMLElement>(id: string): T {
  const found = document.getElementById(id);
  if (!found) throw new Error(`missing #${id}`);
  return found as T;
}

const ui = {
  drop: element<HTMLDivElement>("drop"),
  file: element<HTMLInputElement>("file"),
  url: element<HTMLInputElement>("url"),
  table: element<HTMLInputElement>("table"),
  memory: element<HTMLInputElement>("memory"),
  rowCap: element<HTMLInputElement>("rowcap"),
  source: element<HTMLSpanElement>("source"),
  sql: element<HTMLTextAreaElement>("sql"),
  painted: element<HTMLPreElement>("painted"),
  run: element<HTMLButtonElement>("run"),
  state: element<HTMLSpanElement>("state"),
  error: element<HTMLDivElement>("error"),
  rowCount: element<HTMLSpanElement>("rowcount"),
  rows: element<HTMLTableElement>("rows"),
  wall: element<HTMLElement>("wall"),
  plan: element<HTMLElement>("plan"),
  exec: element<HTMLElement>("exec"),
  bytes: element<HTMLElement>("bytes"),
  reads: element<HTMLElement>("reads"),
  peak: element<HTMLElement>("peak"),
};

function useFile(file: File): void {
  source = file;
  ui.url.value = "";
  ui.source.textContent = `${file.name} (${bytesText(file.size)})`;
}

function useUrl(url: string): void {
  source = url || undefined;
  ui.source.textContent = url || "nothing yet";
}

function useSample(): void {
  ui.table.value = "hits";
  ui.url.value = SAMPLE;
  useUrl(SAMPLE);
}

/** The box's text, coloured under it. A last line that is empty has no height without the line break. */
function paintSql(): void {
  ui.painted.innerHTML = `${sqlHtml(ui.sql.value)}\n`;
}

ui.drop.addEventListener("click", () => ui.file.click());
ui.file.addEventListener("change", () => {
  const file = ui.file.files?.[0];
  if (file) useFile(file);
});
ui.drop.addEventListener("dragover", (event) => {
  event.preventDefault();
  ui.drop.classList.add("over");
});
ui.drop.addEventListener("dragleave", () => ui.drop.classList.remove("over"));
ui.drop.addEventListener("drop", (event) => {
  event.preventDefault();
  ui.drop.classList.remove("over");
  const file = event.dataTransfer?.files[0];
  if (file) useFile(file);
});
ui.url.addEventListener("input", () => useUrl(ui.url.value.trim()));
for (const example of document.querySelectorAll<HTMLButtonElement>("button[data-sql]")) {
  example.addEventListener("click", () => {
    useSample();
    ui.sql.value = example.dataset.sql ?? "";
    paintSql();
  });
}
useSample();
paintSql();
ui.sql.addEventListener("input", paintSql);
ui.run.addEventListener("click", () => void run());
ui.sql.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) void run();
});

async function run(): Promise<void> {
  if (!source) {
    showError("Pick a file or give a URL first.");
    return;
  }
  ui.run.disabled = true;
  ui.error.textContent = "";
  setState("running", "");
  const started = performance.now();
  try {
    const answer = await wcol.query(ui.sql.value, source, {
      table: ui.table.value.trim() || "hits",
      memoryBytes: Number(ui.memory.value) * MIB,
      rowCap: Number(ui.rowCap.value),
    });
    showAnswer(answer, performance.now() - started);
    setState(answer.truncated ? "completed, cut at the row cap" : "completed", "completed");
  } catch (error) {
    ui.wall.textContent = ms(performance.now() - started);
    showError(error instanceof Error ? error.message : String(error));
    setState("failed", "failed");
  } finally {
    ui.run.disabled = false;
  }
}

function setState(text: string, kind: string): void {
  ui.state.className = `pill ${kind}`;
  ui.state.textContent = text;
}

function showError(text: string): void {
  ui.error.textContent = text;
}

function showAnswer(answer: QueryAnswer, wallMs: number): void {
  const { stats } = answer;
  ui.wall.textContent = ms(wallMs);
  ui.plan.textContent = ms(stats.planMs);
  ui.exec.textContent = ms(stats.runMs);
  ui.bytes.textContent = bytesText(stats.bytesRead);
  ui.reads.textContent = String(stats.reads);
  ui.peak.textContent = bytesText(stats.peakMemoryBytes);
  const drawn = answer.rows.slice(0, DRAWN_ROWS);
  ui.rowCount.textContent =
    `${answer.rows.length}${answer.truncated ? "+" : ""}` + (drawn.length < answer.rows.length ? `, first ${drawn.length} shown` : "");
  const head = document.createElement("tr");
  for (const column of answer.columns) head.append(cell("th", column));
  const body = drawn.map((row) => {
    const tr = document.createElement("tr");
    for (const value of row) tr.append(cell("td", value));
    return tr;
  });
  ui.rows.replaceChildren(head, ...body);
}

function cell(tag: "th" | "td", value: unknown): HTMLElement {
  const td = document.createElement(tag);
  const text = value === null ? "NULL" : typeof value === "object" ? JSON.stringify(value) : String(value);
  td.textContent = text;
  td.title = text;
  if (tag === "td" && (typeof value === "number" || (typeof value === "string" && /^-?\d+$/.test(value)))) td.className = "num";
  return td;
}

function ms(value: number): string {
  return value < 10 ? value.toFixed(1) : Math.round(value).toLocaleString();
}

function bytesText(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < MIB) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / MIB).toFixed(1)} MiB`;
}
