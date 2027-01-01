/** "Inside a Parquet file": a whole small file, byte by byte. */

import { number, type Part, steps, table } from "./parts.ts";
import { type Chunk, type Field, int32In, type Page, type ParquetFile, type Range, readParquetBytes, structIn, structsIn, textOf } from "./parquet-bytes.ts";
import type { SmallFile } from "./record.ts";

const hex = (bytes: Uint8Array) => [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join(" ");

/** Names of the numbers that fields hold, from the Parquet format. */
const NAMES: { readonly [field: string]: readonly [text: string, names: { readonly [value: number]: string }] } = {
  type: ["type", { 1: "INT32", 6: "BYTE_ARRAY, for text" }],
  repetition_type: ["repetition", { 0: "required", 1: "optional: a row may have no value" }],
  codec: ["compression", { 0: "none" }],
  encoding: ["encoding", { 0: "plain", 8: "ids of a dictionary" }],
};

function meaning({ name, value }: Field): string {
  if (typeof value === "number") return NAMES[name]?.[1][value] ?? number(value);
  if (name.endsWith("_value")) return number(int32In([{ name, value, from: 0, to: 0 }], name));
  return value instanceof Uint8Array ? textOf(value) : String(value);
}

const nameOf = (name: string) => NAMES[name]?.[0] ?? name.replaceAll("_", " ");

/** Equal ids that follow one another, with their first and last rows, from 1. */
function stretches(ids: readonly number[]): readonly { readonly id: number; readonly first: number; readonly last: number }[] {
  const starts = ids.flatMap((id, row) => (id === ids[row - 1] ? [] : [row]));
  return starts.map((start, index) => ({ id: ids[start]!, first: start + 1, last: starts[index + 1] ?? ids.length }));
}

/** The steps, by number, whose bytes stand out in the figure. */
type Mark = Range & { readonly step: number };

/** The file's bytes, those that the same steps mark together. */
function bytesFigure(bytes: Uint8Array, marks: readonly Mark[]): string {
  const stepsAt = [...bytes].map((_, at) => marks.filter(({ from, to }) => at >= from && at < to).map(({ step }) => step).join(" "));
  const starts = stepsAt.flatMap((steps, at) => (steps === stepsAt[at - 1] ? [] : [at]));
  const spans = starts.map((from, index) => `<span data-at="${stepsAt[from]}">${hex(bytes.subarray(from, starts[index + 1] ?? bytes.length))}</span>`);
  return `<figure class="bytes" role="img" aria-label="The file's ${bytes.length} bytes in hexadecimal. Those of this step stand out.">${spans.join(" ")}</figure>`;
}

const bodyOf = <Kind extends Page["body"]["kind"]>(chunk: Chunk, kind: Kind) => {
  const page = chunk.pages.find((each) => each.body.kind === kind);
  if (!page) throw new Error(`${chunk.name} has no page of ${kind}`);
  return { ...page, body: page.body as Extract<Page["body"], { kind: Kind }> };
};

export function parquetPage({ bytes, rows }: SmallFile): string {
  const file: ParquetFile = readParquetBytes(bytes);
  const [text, whole] = file.rowGroups[0]! as [Chunk, Chunk];
  const [dictionary, ids] = [bodyOf(text, "dictionary"), bodyOf(text, "ids")];
  const cell = (range: Range) => `<code>${hex(bytes.subarray(range.from, range.to))}</code>`;
  const fields = (list: readonly Field[]) => list.map((field) => [nameOf(field.name), cell(field), meaning(field)]);
  const named = (list: readonly Field[], names: readonly string[]) => fields(list.filter(({ name }) => names.includes(name)));
  const FIELDS = ["Field", "Bytes", "Meaning"];

  const schema = structsIn(file.footer.fields, "schema").slice(1);
  const entry = whole.entry.value as readonly Field[];
  const statistics = structIn(entry, "statistics");
  const present = ids.body.levels;

  const at = (step: number, ...ranges: readonly Range[]): readonly Mark[] => ranges.map(({ from, to }) => ({ from, to, step }));
  const parts: readonly (Part & { readonly marks: readonly Mark[] })[] = [
    {
      title: "Start at the end",
      marks: at(1, file.length, { from: file.length.to, to: bytes.length }),
      body: `<p>A reader starts with the last eight bytes. They say where the footer begins, and that this is a Parquet file.</p>
${table(FIELDS, [["footer's length", cell(file.length), `${file.footer.to - file.footer.from} bytes`], ["end mark", cell({ from: file.length.to, to: bytes.length }), "PAR1"]])}`,
    },
    {
      title: "The columns",
      marks: at(2, ...schema.map((column) => ({ from: column[0]!.from, to: column.at(-1)!.to }))),
      body: `<p>The footer lists the columns. Each field starts with a byte that gives its type, and its number as a step from the last one. The format says what the numbers mean, so names like &ldquo;repetition&rdquo; are not in the file.</p>
${table(FIELDS, schema.flatMap((column) => named(column, ["name", "type", "repetition_type"])))}`,
    },
    {
      title: "Where a column is",
      marks: at(3, whole.entry),
      body: `<p>For each row group, the footer says where each column lies, how long it is, and its smallest and largest value. This is the entry for <code>${whole.name}</code>. Statistics keep a value as the column does, the lowest byte first.</p>
${table(FIELDS, [...named(entry, ["num_values", "total_compressed_size", "dictionary_page_offset", "data_page_offset"]), ...named(statistics, ["min_value", "max_value"])])}
<p>With these two values, WCOL can tell when a <code>WHERE</code> clause matches no row of a row group, and skip it.</p>`,
    },
    {
      title: "The dictionary",
      marks: at(4, dictionary),
      body: `<p>Now the data. <code>${text.name}</code> begins at byte ${text.from} with its dictionary: every value it holds, once. A header comes first, then each text after its length.</p>
${table(FIELDS, [
  ["header", cell(dictionary.header), `${dictionary.body.entries.length} values in ${dictionary.to - dictionary.header.to} bytes`],
  ...dictionary.body.entries.map((value, id) => [`id ${id}`, cell(value), value.value]),
])}`,
    },
    {
      title: "The ids",
      marks: at(5, ids),
      body: `<p>The rows come next, as ids of that dictionary. With ${dictionary.body.entries.length} values, an id needs only ${ids.body.width.value} bits, so eight rows fit in ${ids.body.width.value} bytes.</p>
${table(FIELDS, [
  ["header", cell(ids.header), `${rows.rows.length} rows in ${ids.to - ids.header.to} bytes`],
  ["present", cell(present), "every row has a value"],
  ["width", cell(ids.body.width), `${ids.body.width.value} bits an id`],
  ...ids.body.runs.map((run) => ["ids", cell(run), run.ids.join(" ")]),
])}`,
    },
    {
      title: "The rows",
      marks: at(6, text),
      body: `<p>Look each id up, and the column is back. To count the rows of each model, WCOL reads these ${text.to - text.from} bytes and leaves the other column alone. It compares the ids, not the texts, so it looks up a run of equal ids just once.</p>
${table(["Rows", "Id", text.name], stretches(ids.body.runs.flatMap((run) => run.ids)).map(({ id, first, last }) => [first === last ? first : `${first} to ${last}`, id, dictionary.body.entries[id]!.value]))}`,
    },
  ];

  return `<p>WCOL reads Parquet files, on their own or as the data of an Iceberg table. A file keeps each column together, in row groups, with a footer that says where everything is. This is a whole one: ${bytes.length} bytes, with ${rows.rows.length} rows and two columns of our sample. WCOL wrote it when this page was built.</p>
${steps(bytesFigure(bytes, parts.flatMap(({ marks }) => marks)), parts)}`;
}
