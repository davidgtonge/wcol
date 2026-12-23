/** Runs the docs' samples in the page. All of them share one engine, and none of it is fetched before a reader reaches for a Run button. */

import { bytesText, errorText, msText, tableRows } from "../src/browser/answer.ts";
import { createWcol, type QueryAnswer, type QueryOptions, type Wcol } from "../src/browser/client.ts";
import { sqlPieces } from "../src/browser/highlight.ts";

const SAMPLE = new URL("playground/data/hits_subset_500k.parquet", import.meta.url).href;
const ROW_CAP = 200;
/** A reader is told before a query reads more than this, a second's worth at 40 Mbit/s. The docs' own read under 1.5 MB, but for one that searches in links. */
const LARGE_DOWNLOAD_BYTES = 5_000_000;

/** The page's one engine, so one worker, which compiles it once and runs a query at a time. One that did not load is not kept. */
let engine: Promise<Wcol> | undefined;

function loadEngine(): Promise<Wcol> {
  engine ??= openEngine().catch((error: unknown) => {
    engine = undefined;
    throw error;
  });
  return engine;
}

/** A count needs only the file's footer: with it the worker has compiled the engine, and keeps the footer for the queries to come. */
async function openEngine(): Promise<Wcol> {
  const wcol = createWcol(new URL("playground/worker.js", import.meta.url));
  try {
    await wcol.query("SELECT COUNT(*) FROM hits", SAMPLE);
    return wcol;
  } catch (error) {
    wcol.terminate();
    throw new Error(`The engine did not load (${errorText(error)}). Press Run to try again.`, { cause: error });
  }
}

const loadEarly = () => void loadEngine().catch(() => {}); // A run says what is wrong.

function part(box: Element, selector: string): HTMLElement {
  const found = box.querySelector<HTMLElement>(selector);
  if (!found) throw new Error(`a sample without ${selector}`);
  return found;
}

function button(text: string, title: string, onClick: () => void): HTMLButtonElement {
  const made = document.createElement("button");
  Object.assign(made, { type: "button", textContent: text, title, onclick: onClick });
  return made;
}

function tableOf(answer: QueryAnswer): HTMLElement {
  const scroll = document.createElement("div");
  scroll.className = "scroll";
  scroll.append(document.createElement("table"));
  scroll.firstElementChild?.append(...tableRows(answer));
  return scroll;
}

/** `sql` in its colours. Built of nodes, so that what a reader types is never read as HTML. */
function painted(sql: string): (Node | string)[] {
  return sqlPieces(sql).map(({ text, kind }) => (kind ? Object.assign(document.createElement("span"), { className: `hl-${kind}`, textContent: text }) : text));
}

function summary({ rows, truncated, stats }: QueryAnswer): string {
  const count = `${truncated ? "The first " : ""}${rows.length} ${rows.length === 1 ? "row" : "rows"}`;
  // The footer is here since the engine loaded.
  const read = stats.bytesRead === 0 ? "the file's footer alone" : `${bytesText(stats.bytesRead)} of the file`;
  return `${count} in ${msText(stats.planMs + stats.runMs)} ms, from ${read}. This ran in your browser.`;
}

/** Makes a sample's query one to run and to change, and its answer the last run's. */
function setUp(box: Element): void {
  const query = part(box, ".sql");
  const answer = part(box, ".answer");
  const note = part(box, ".note");
  const options: QueryOptions = JSON.parse(query.dataset.options ?? "{}");
  const written = query.innerText;
  const printed = [...answer.childNodes];
  /** The query whose large download the reader was told of last. Who presses Run again for it means it. */
  let announced: string | undefined;

  const say = (text: string, isError = false) => {
    note.textContent = text;
    note.classList.toggle("bad", isError);
  };

  async function run(): Promise<void> {
    if (runs.ariaDisabled === "true") return;
    runs.ariaDisabled = "true";
    resets.hidden = true;
    const sql = query.innerText;
    const mostBytes = sql === announced ? Number.POSITIVE_INFINITY : LARGE_DOWNLOAD_BYTES;
    let bytes = 0;
    const confirmDownload = (more: number) => (bytes += more) <= mostBytes;
    try {
      say("Loading the engine…");
      const wcol = await loadEngine();
      say("Running…");
      const ran = await wcol.query(sql, SAMPLE, { ...options, rowCap: ROW_CAP, confirmDownload });
      answer.replaceChildren(tableOf(ran));
      say(summary(ran));
    } catch (error) {
      if (bytes > mostBytes) {
        announced = sql;
        say(`This query downloads about ${bytesText(bytes)} of the file. Press Run again to go on.`);
      } else {
        answer.replaceChildren();
        say(errorText(error), true);
      }
    }
    runs.ariaDisabled = "false";
    resets.hidden = false;
  }

  function reset(): void {
    query.replaceChildren(...painted(written));
    answer.replaceChildren(...printed);
    say("");
    resets.hidden = true;
    runs.focus();
  }

  const runs = button("Run", "Run this query in your browser", () => void run());
  const resets = button("Reset", "Back to the query and the answer as they were", reset);
  runs.className = "run";
  resets.hidden = true;
  runs.addEventListener("pointerenter", loadEarly);
  runs.addEventListener("focus", loadEarly);
  const bar = part(box, ".bar");
  part(bar, "span").after(resets);
  bar.append(runs);

  const editable = { contenteditable: "plaintext-only", role: "textbox", "aria-multiline": "true", "aria-label": "Query", spellcheck: "false", autocapitalize: "off" };
  for (const [name, value] of Object.entries(editable)) query.setAttribute(name, value);
  query.addEventListener("input", () => (resets.hidden = runs.ariaDisabled === "true"));
  query.addEventListener("blur", () => query.replaceChildren(...painted(query.innerText)));
  query.addEventListener("keydown", (event) => {
    if (event.key !== "Enter" || !(event.metaKey || event.ctrlKey)) return;
    event.preventDefault();
    void run();
  });
}

for (const query of document.querySelectorAll(".sql")) setUp(query.closest(".snippet") ?? query);
