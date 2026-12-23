/** What the walkthroughs' pages are made of: parts shown one at a time, tables, and numbers as text. */

import { sqlHtml } from "../../src/browser/highlight.ts";

export type Part = { readonly title: string; readonly body: string };

/**
 * `figure`, and one of `parts` at a time, picked by radio buttons. The checked button is all there
 * is to remember, and walkthroughs.css shows what belongs to it: the part, and the marks of the
 * figure whose `data-at` has its number. Without `:has()` everything shows.
 */
function pickOne(kind: "steps" | "choices", legend: string, parts: readonly Part[], figure: string): string {
  if (parts.length > 8) throw new Error("walkthroughs.css has rules for eight parts");
  const button = ({ title }: Part, at: number) =>
    `<label><input type="radio" name="part" value="${at + 1}"${at === 0 ? " checked" : ""}${kind === "steps" ? ` aria-label="Step ${at + 1}: ${title}"` : ""}><span>${kind === "steps" ? at + 1 : title}</span></label>`;
  return `<div class="walk">
<fieldset class="${kind}"><legend>${legend}</legend>${parts.map(button).join("")}</fieldset>
${figure}
<div class="parts" aria-live="polite">
${parts.map(({ title, body }, at) => `<section data-at="${at + 1}">\n<h2>${title}</h2>\n${body}\n</section>`).join("\n")}
</div>
</div>`;
}

export const steps = (figure: string, parts: readonly Part[]) => pickOne("steps", "Step", parts, figure);
export const choices = (legend: string, parts: readonly Part[]) => pickOne("choices", legend, parts, "");

export const sql = (query: string) => `<pre><code>${sqlHtml(query)}</code></pre>`;

export function table(head: readonly string[], rows: readonly (readonly (string | number)[])[]): string {
  const line = (cells: readonly (string | number)[], cell: "th" | "td") => `<tr>${cells.map((text) => `<${cell}>${text}</${cell}>`).join("")}</tr>`;
  return `<div class="scroll"><table>\n<thead>${line(head, "th")}</thead>\n<tbody>\n${rows.map((row) => line(row, "td")).join("\n")}\n</tbody>\n</table></div>`;
}

export const number = (value: number) => value.toLocaleString("en-GB", { maximumFractionDigits: 1 });

export function size(bytes: number): string {
  if (bytes < 10_000) return `${number(bytes)} bytes`;
  return bytes < 1_000_000 ? `${Math.round(bytes / 1000)} KB` : `${number(bytes / 1_000_000)} MB`;
}

/** "1", "1 and 2", "1, 2 and 3". */
export const listed = (items: readonly (string | number)[]) => (items.length < 2 ? items.join("") : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`);
export const sum = (values: readonly number[]) => values.reduce((total, value) => total + value, 0);
