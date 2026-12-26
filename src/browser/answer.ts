/** How a page shows what a query gave: its rows as a table's, sizes and times as text, and an error in its own words. */

import type { QueryAnswer } from "./protocol.ts";
import { messageOf } from "../runtime/error-class.ts";

const MIB = 1024 * 1024;

/** The rows of a table for `answer`: its columns' names, then its rows. A column of numbers is of the class `num`. */
export function tableRows({ columns, rows }: Pick<QueryAnswer, "columns" | "rows">): HTMLTableRowElement[] {
  const numbers = columns.map((_, at) => rows.every((row) => isNumber(row[at])));
  const row = (tag: "th" | "td", values: readonly unknown[]) => {
    const tr = document.createElement("tr");
    tr.append(...values.map((value, at) => cell(tag, value, numbers[at] === true)));
    return tr;
  };
  return [row("th", columns), ...rows.map((values) => row("td", values))];
}

/** Of a number, a whole number too long for one, which is text (`QueryAnswer`), or NULL. */
const isNumber = (value: unknown) => value === null || typeof value === "number" || (typeof value === "string" && /^-?\d+$/.test(value));

function cell(tag: "th" | "td", value: unknown, isNumber: boolean): HTMLElement {
  const td = document.createElement(tag);
  const text = value === null ? "NULL" : typeof value === "object" ? JSON.stringify(value) : String(value);
  td.textContent = text;
  td.title = text;
  if (isNumber) td.className = "num";
  return td;
}

export function msText(value: number): string {
  return value < 10 ? value.toFixed(1) : Math.round(value).toLocaleString();
}

export function bytesText(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < MIB) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * MIB) return `${(bytes / MIB).toFixed(1)} MiB`;
  return `${(bytes / MIB / 1024).toFixed(1)} GiB`;
}

/** What went wrong, without the name of the step that found it. */
export function errorText(error: unknown): string {
  return messageOf(error).replace(/^plan job: /, "");
}
