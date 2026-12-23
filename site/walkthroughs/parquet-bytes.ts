/**
 * What each byte of a small Parquet file is, for the page that shows them. It reads the kinds of
 * page that WCOL writes (uncompressed, one level of nullable columns) and throws at any other.
 */

export type Range = { readonly from: number; readonly to: number };
/** A value and the byte after it. */
type Read<T> = { readonly value: T; readonly to: number };

type Value = number | boolean | string | Uint8Array | readonly Field[] | readonly (readonly Field[])[];
/** A field of a Thrift struct, by its name in the Parquet format. */
export type Field = Range & { readonly name: string; readonly value: Value };

/** The fields to name, by number, and what is inside those that hold structs. */
type Struct = { readonly [id: number]: string | readonly [name: string, inside: Struct] };

const STATISTICS: Struct = { 5: "max_value", 6: "min_value" };
const COLUMN: Struct = {
  1: "type", 2: "encodings", 3: "path_in_schema", 4: "codec", 5: "num_values", 6: "total_uncompressed_size", 7: "total_compressed_size",
  9: "data_page_offset", 11: "dictionary_page_offset", 12: ["statistics", STATISTICS],
};
const ROW_GROUP: Struct = { 1: ["columns", { 2: "file_offset", 3: ["meta_data", COLUMN] }], 2: "total_byte_size", 3: "num_rows", 5: "file_offset", 6: "total_compressed_size" };
const FILE: Struct = {
  1: "version", 2: ["schema", { 1: "type", 3: "repetition_type", 4: "name", 5: "num_children", 6: "converted_type", 10: "logicalType" }],
  3: "num_rows", 4: ["row_groups", ROW_GROUP], 6: "created_by",
};
const PAGE: Struct = {
  1: "type", 2: "uncompressed_page_size", 3: "compressed_page_size",
  5: ["data_page_header", { 1: "num_values", 2: "encoding", 3: "definition_level_encoding", 4: "repetition_level_encoding" }],
  7: ["dictionary_page_header", { 1: "num_values", 2: "encoding" }],
};

export const int32 = (bytes: Uint8Array, at = 0) => new DataView(bytes.buffer, bytes.byteOffset).getInt32(at, true);
export const textOf = (bytes: Uint8Array) => new TextDecoder().decode(bytes);

function varint(bytes: Uint8Array, at: number): Read<number> {
  const byte = bytes[at]!;
  if (byte < 0x80) return { value: byte, to: at + 1 };
  const rest = varint(bytes, at + 1);
  return { value: (byte & 0x7f) + rest.value * 0x80, to: rest.to };
}

function signed(bytes: Uint8Array, at: number): Read<number> {
  const { value, to } = varint(bytes, at);
  return { value: value % 2 === 0 ? value / 2 : -(value + 1) / 2, to };
}

/** A value of the compact protocol, from its type's number there. */
function thriftValue(bytes: Uint8Array, at: number, type: number, inside: Struct): Read<Value> {
  switch (type) {
    case 1:
    case 2:
      return { value: type === 1, to: at };
    case 5:
    case 6:
      return signed(bytes, at);
    case 8: {
      const length = varint(bytes, at);
      const to = length.to + length.value;
      return { value: bytes.subarray(length.to, to), to };
    }
    case 9:
      return thriftList(bytes, at, inside);
    case 12:
      return thriftStruct(bytes, at, inside);
    default:
      throw new Error(`Thrift type ${type} at byte ${at}`);
  }
}

function thriftList(bytes: Uint8Array, at: number, inside: Struct): Read<Value> {
  const [short, type] = [bytes[at]! >> 4, bytes[at]! & 15];
  const length = short < 15 ? { value: short, to: at + 1 } : varint(bytes, at + 1);
  const items: Value[] = [];
  let to = length.to;
  for (let item = 0; item < length.value; item++) {
    const read = thriftValue(bytes, to, type, inside);
    items.push(read.value);
    to = read.to;
  }
  if (type === 12) return { value: items as (readonly Field[])[], to };
  return { value: items.map((item) => (item instanceof Uint8Array ? textOf(item) : String(item))).join(", "), to };
}

function thriftStruct(bytes: Uint8Array, from: number, struct: Struct): Read<readonly Field[]> {
  const fields: Field[] = [];
  let [at, id] = [from, 0];
  while (bytes[at] !== 0) {
    const [step, type] = [bytes[at]! >> 4, bytes[at]! & 15];
    if (step === 0) throw new Error(`a long Thrift field number at byte ${at}`);
    id += step;
    const known = struct[id] ?? `field ${id}`;
    const [name, inside] = typeof known === "string" ? [known, {}] : known;
    const { value, to } = thriftValue(bytes, at + 1, type, inside);
    fields.push({ name, from: at, to, value });
    at = to;
  }
  return { value: fields, to: at + 1 };
}

export function fieldIn(fields: readonly Field[], name: string): Field {
  const field = fields.find((each) => each.name === name);
  if (!field) throw new Error(`no field ${name}`);
  return field;
}

export function numberIn(fields: readonly Field[], name: string): number {
  const { value } = fieldIn(fields, name);
  if (typeof value !== "number") throw new Error(`${name} is no number`);
  return value;
}

export function textIn(fields: readonly Field[], name: string): string {
  const { value } = fieldIn(fields, name);
  if (typeof value === "string") return value;
  if (value instanceof Uint8Array) return textOf(value);
  throw new Error(`${name} is no text`);
}

/** A number that statistics keep as its bytes in the column. */
export const int32In = (fields: readonly Field[], name: string) => int32(fieldIn(fields, name).value as Uint8Array);

export const structIn = (fields: readonly Field[], name: string) => fieldIn(fields, name).value as readonly Field[];
export const structsIn = (fields: readonly Field[], name: string) => fieldIn(fields, name).value as readonly (readonly Field[])[];

/** Ids that follow one another: one id repeated, or eight at a time, packed in `width` bits each. */
export type Run = Range & { readonly packed: boolean; readonly ids: readonly number[] };

function idRuns(bytes: Uint8Array, { from, to }: Range, width: number, count: number): readonly Run[] {
  const runs: Run[] = [];
  let [at, left] = [from, count];
  while (at < to && left > 0) {
    const head = varint(bytes, at);
    const packed = head.value % 2 === 1;
    const size = packed ? (head.value >> 1) * width : Math.ceil(width / 8);
    const bits = [...bytes.subarray(head.to, head.to + size)].flatMap((byte) => Array.from({ length: 8 }, (_, bit) => (byte >> bit) & 1));
    const id = (first: number) => bits.slice(first, first + width).reduce((sum, bit, place) => sum + (bit << place), 0);
    const ids = Array.from({ length: Math.min(left, packed ? (head.value >> 1) * 8 : head.value >> 1) }, (_, place) => id(packed ? place * width : 0));
    runs.push({ from: at, to: head.to + size, packed, ids });
    at = head.to + size;
    left -= ids.length;
  }
  return runs;
}

type Plain = Range & { readonly value: number | string };

export type Page = Range & {
  readonly header: Range & { readonly fields: readonly Field[] };
  readonly body:
    | { readonly kind: "dictionary"; readonly entries: readonly Plain[] }
    /** `levels` say which rows have a value, `width` how many bits an id takes. */
    | { readonly kind: "ids"; readonly levels: Range; readonly width: Range & { readonly value: number }; readonly runs: readonly Run[] };
};

const [DATA_PAGE, DICTIONARY_PAGE] = [0, 2];
const RLE_DICTIONARY = 8;
const [INT32, BYTE_ARRAY] = [1, 6];

/** Values one after another: four bytes a number, or a text's length and then its bytes. */
function plainValues(bytes: Uint8Array, { from, to }: Range, type: number): readonly Plain[] {
  if (type !== INT32 && type !== BYTE_ARRAY) throw new Error(`values of type ${type} at byte ${from}`);
  const values: Plain[] = [];
  for (let at = from; at < to; at = values.at(-1)!.to) {
    const start = at + 4;
    const end = type === INT32 ? start : start + int32(bytes, at);
    values.push({ from: at, to: end, value: type === INT32 ? int32(bytes, at) : textOf(bytes.subarray(start, end)) });
  }
  return values;
}

function pageAt(bytes: Uint8Array, from: number, type: number): Page {
  const { value: fields, to: start } = thriftStruct(bytes, from, PAGE);
  const to = start + numberIn(fields, "compressed_page_size");
  const page = { from, to, header: { from, to: start, fields } };
  if (numberIn(fields, "type") === DICTIONARY_PAGE) return { ...page, body: { kind: "dictionary", entries: plainValues(bytes, { from: start, to }, type) } };
  if (numberIn(fields, "type") !== DATA_PAGE) throw new Error(`a page that is neither data nor a dictionary at byte ${from}`);

  const header = structIn(fields, "data_page_header");
  const levels = { from: start, to: start + 4 + int32(bytes, start) };
  const encoding = numberIn(header, "encoding");
  if (encoding !== RLE_DICTIONARY) throw new Error(`encoding ${encoding} at byte ${from}`);
  const width = { from: levels.to, to: levels.to + 1, value: bytes[levels.to]! };
  return { ...page, body: { kind: "ids", levels, width, runs: idRuns(bytes, { from: width.to, to }, width.value, numberIn(header, "num_values")) } };
}

/** A column's part of a row group, with its entry in the footer. */
export type Chunk = Range & { readonly name: string; readonly entry: Field; readonly pages: readonly Page[] };

/** Where a column chunk begins: at its dictionary, if it has one. */
export function chunkStart(metadata: readonly Field[]): number {
  const offsets = metadata.filter(({ name }) => name === "data_page_offset" || name === "dictionary_page_offset");
  return Math.min(...offsets.map(({ name }) => numberIn(metadata, name)));
}

function chunkOf(bytes: Uint8Array, entry: Field): Chunk {
  const fields = entry.value as readonly Field[];
  const from = chunkStart(fields);
  const to = from + numberIn(fields, "total_compressed_size");
  const pages: Page[] = [];
  for (let at = from; at < to; at = pages.at(-1)!.to) pages.push(pageAt(bytes, at, numberIn(fields, "type")));
  return { name: textIn(fields, "path_in_schema"), from, to, entry, pages };
}

/** A footer's fields, from the bytes of the footer alone. */
export const readFooter = (footer: Uint8Array): readonly Field[] => thriftStruct(footer, 0, FILE).value;

export type ParquetFile = {
  readonly bytes: Uint8Array;
  readonly footer: Range & { readonly fields: readonly Field[] };
  /** Where the footer's length is: the last eight bytes, but for the end mark. */
  readonly length: Range;
  readonly rowGroups: readonly (readonly Chunk[])[];
};

/** From the end, as a reader does: the last eight bytes, the footer, then the pages it points to. */
export function readParquetBytes(bytes: Uint8Array): ParquetFile {
  const magic = (at: number) => textOf(bytes.subarray(at, at + 4));
  if (magic(0) !== "PAR1" || magic(bytes.length - 4) !== "PAR1") throw new Error("not a Parquet file");
  const length = { from: bytes.length - 8, to: bytes.length - 4 };
  const from = length.from - int32(bytes, length.from);
  const { value: fields } = thriftStruct(bytes, from, FILE);
  const rowGroups = structsIn(fields, "row_groups").map((group) => structsIn(group, "columns").map((column) => chunkOf(bytes, fieldIn(column, "meta_data"))));
  return { bytes, footer: { from, to: length.from, fields }, length, rowGroups };
}
