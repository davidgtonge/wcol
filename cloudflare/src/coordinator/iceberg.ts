/**
 * An Iceberg table as a job's sources: its catalog says where its metadata is, and the
 * metadata, read from R2, names its data files. Which file to read next is the planner's
 * decision (`readIcebergTable`). Catalogs and the buckets they may name are this deployment's:
 * a job names a catalog, never a URL, a token or a bucket of its own.
 */
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import { type IcebergName, type IcebergRead, type JobSource, type JobSourceLocation, readIcebergTable } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import { messageOf, WcolError } from "../../../src/runtime/error-class.ts";
import { concatBytes } from "../../../src/runtime/host/bytes.ts";
import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { sourceBucket } from "../node/node.ts";
import { validateObjectKey } from "../r2.ts";
import type { GraphJobEnv } from "./env.ts";
import { jsonObject } from "./record.ts";

/** A catalog of the Iceberg REST protocol, as `WCOL_ICEBERG_CATALOGS` gives it by name. */
export type IcebergCatalog = {
  readonly uri: string;
  readonly warehouse: string;
  /** The R2 buckets its tables may lie in, each with the source bucket name jobs read it by. */
  readonly buckets: Readonly<Record<string, string>>;
};

type R2Location = Extract<JobSourceLocation, { bucket: string }>;

const CATALOG_TIMEOUT_MS = 15_000;
/** Metadata files read at once. */
const METADATA_READS = 16;
/**
 * Metadata one table may have, its deleted rows included. While its files are listed this Worker,
 * of 128 MB, holds it twice, here and in the planner's memory, beside what the planner makes of it
 * (`Room::MAX_BYTES`, 40 MiB) and the list of files, up to 30 MiB.
 */
const METADATA_MAX_MIB = 16;

/** The catalog this deployment calls `name`. A setting it cannot read fails the job, naming it. */
export function icebergCatalog(env: Pick<GraphJobEnv, "WCOL_ICEBERG_CATALOGS">, name: string): IcebergCatalog {
  const invalid = () => new WcolError("bug", "WCOL_ICEBERG_CATALOGS must be a JSON object of catalogs, each with uri, warehouse and buckets");
  let catalogs: unknown;
  try {
    catalogs = JSON.parse(env.WCOL_ICEBERG_CATALOGS?.trim() || "{}");
  } catch {
    throw invalid();
  }
  if (catalogs === null || typeof catalogs !== "object") throw invalid();
  if (!Object.hasOwn(catalogs, name)) throw new WcolError("bad_input", `no Iceberg catalog ${name} is configured here`);
  const catalog = (catalogs as Record<string, Partial<IcebergCatalog> | null>)[name];
  const buckets = catalog?.buckets;
  if (typeof catalog?.uri !== "string" || typeof catalog.warehouse !== "string" || buckets === null || typeof buckets !== "object") throw invalid();
  return { uri: catalog.uri.replace(/\/+$/, ""), warehouse: catalog.warehouse, buckets };
}

/** Where jobs read `path`, a file of a table of `catalog`. */
export function fileLocation(catalog: IcebergCatalog, path: string): R2Location {
  const [, bucket, key] = /^(?:s3|s3a|s3n|r2):\/\/([^/]+)\/(.+)$/.exec(path) ?? [];
  if (bucket === undefined || key === undefined) throw new WcolError("refused", `an Iceberg table's file is not in R2: ${path}`);
  const name = Object.hasOwn(catalog.buckets, bucket) ? catalog.buckets[bucket] : undefined;
  if (name === undefined) throw new WcolError("refused", `an Iceberg table's file is in bucket ${bucket}, which its catalog does not list here`);
  if (!validateObjectKey(key)) throw new WcolError("refused", `WCOL does not read an object of this key: ${key}`);
  return { bucket: name, key };
}

/** One request to a catalog, with its token. What it answers is the caller's to read. */
function catalogFetch(url: string, token: string, body?: string): Promise<Response> {
  return fetch(url, {
    method: body === undefined ? "GET" : "POST",
    headers: { authorization: `Bearer ${token}`, accept: "application/json", ...(body === undefined ? {} : { "content-type": "application/json" }) },
    body,
    // A redirect would take the token elsewhere.
    redirect: "manual",
    signal: AbortSignal.timeout(CATALOG_TIMEOUT_MS),
  });
}

/** Why a catalog's answer of `status` fails a request. Its body is not said: it may hold the token. */
export function catalogError(status: number, what: string): WcolError {
  const transient = status >= 500 || status === 429;
  return new WcolError(transient ? "retryable" : "bad_input", `the Iceberg catalog answered ${status} for ${what}`);
}

const METADATA_MAX_BYTES = METADATA_MAX_MIB * 1024 * 1024;

function metadataTooLarge(): WcolError {
  return new WcolError("refused", `an Iceberg table's metadata is more than ${METADATA_MAX_MIB} MiB; expiring old snapshots, rewriting manifests and compacting deletes make it smaller`);
}

/** `body`, whole: refused once it passes `METADATA_MAX_MIB`, as an answer need not say its size. */
async function readMetadata(body: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let held = 0;
  for (;;) {
    const next = await reader.read();
    if (next.done) return concatBytes(chunks);
    held += next.value.byteLength;
    if (held > METADATA_MAX_BYTES) {
      await reader.cancel().catch(() => undefined);
      throw metadataTooLarge();
    }
    chunks.push(next.value);
  }
}

/** The answer to a `GET`, read whole. */
async function catalogGet(url: string, token: string, what: string): Promise<Uint8Array> {
  let response: Response;
  try {
    response = await catalogFetch(url, token);
    if (response.ok) return response.body ? await readMetadata(response.body) : new Uint8Array();
  } catch (error) {
    if (error instanceof WcolError) throw error;
    throw new WcolError("retryable", `the Iceberg catalog did not answer for ${what}: ${messageOf(error)}`);
  }
  await response.body?.cancel();
  throw catalogError(response.status, what);
}

/**
 * The JSON object the catalog answered `what` with. Anything else is retryable: a gateway before
 * a failing catalog answers so, and an append asks at its commit, after its files are written.
 */
export function catalogObject(answer: Uint8Array, what: string): Record<string, unknown> {
  const object = jsonObject(new TextDecoder().decode(answer));
  if (!object) throw new WcolError("retryable", `the Iceberg catalog's answer for ${what} is not a JSON object`);
  return object;
}

/** A table of a catalog of this deployment: how to load it, and to post a commit to it. */
export type CatalogTable = {
  readonly catalog: IcebergCatalog;
  readonly what: string;
  /** The catalog's answer to loading the table, with `query`. */
  load(query?: string): Promise<Uint8Array>;
  /** Post `body`, an update of the table. Rejects if no answer came. */
  update(body: string): Promise<Response>;
};

export async function catalogTable(env: GraphJobEnv, name: IcebergName): Promise<CatalogTable> {
  const catalog = icebergCatalog(env, name.catalog);
  const secret = `WCOL_ICEBERG_TOKEN_${name.catalog.toUpperCase()}`;
  const token = (env as Readonly<Record<string, unknown>>)[secret];
  if (typeof token !== "string" || token.length === 0) throw new WcolError("bug", `the secret ${secret} is not set`);
  const config = catalogObject(await catalogGet(`${catalog.uri}/v1/config?warehouse=${encodeURIComponent(catalog.warehouse)}`, token, `warehouse ${catalog.warehouse}`), `warehouse ${catalog.warehouse}`);
  const prefixOf = (from: unknown) => (from as { prefix?: unknown } | null | undefined)?.prefix;
  const prefix = prefixOf(config.overrides) ?? prefixOf(config.defaults);
  const namespace = encodeURIComponent(name.namespace.join("\u001f"));
  const path = `${typeof prefix === "string" ? `${prefix}/` : ""}namespaces/${namespace}/tables/${encodeURIComponent(name.table)}`;
  const url = `${catalog.uri}/v1/${path}`;
  const what = `table ${[...name.namespace, name.table].join(".")}`;
  return {
    catalog,
    what,
    load: (query = "") => catalogGet(`${url}${query}`, token, what),
    update: (body) => catalogFetch(url, token, body),
  };
}

/** Where the catalog says the table's current metadata is. */
async function metadataLocation(table: CatalogTable): Promise<string> {
  const loaded = catalogObject(await table.load("?snapshots=refs"), table.what);
  const location = loaded["metadata-location"];
  if (typeof location !== "string") throw new WcolError("bad_input", `the Iceberg catalog gave no metadata location for ${table.what}`);
  return location;
}

/**
 * A reader of files of `catalog`'s tables, whole or in part: at most `METADATA_MAX_MIB` of
 * them in all, and `METADATA_READS` at once.
 */
export function metadataReader(env: GraphJobEnv, catalog: IcebergCatalog): (file: IcebergRead) => Promise<Uint8Array> {
  let held = 0;
  const limit = createLimiter(METADATA_READS);
  return (file) =>
    limit(async () => {
      const { bucket, key } = fileLocation(catalog, file.path);
      const range = "offset" in file ? { offset: file.offset, length: file.length } : undefined;
      const object = await sourceBucket(env, bucket).get(key, range && { range });
      if (!object || object.body === null) throw new WcolError("bad_input", `object not found: ${bucket}/${key}`);
      held += range?.length ?? object.size ?? 0;
      if (held > METADATA_MAX_BYTES) {
        await object.body?.cancel();
        throw metadataTooLarge();
      }
      return new Uint8Array(await object.arrayBuffer());
    });
}

/**
 * Table `name`, number `at` of those of a job of `body`, as of its current snapshot (`table`, the
 * planner's own text) and its data files that the job reads.
 */
async function icebergTable(env: GraphJobEnv, wasm: WcolStreamWasm, body: string, name: IcebergName, at: number): Promise<{ table: string; sources: JobSourceLocation[] }> {
  const table = await catalogTable(env, name);
  const { catalog } = table;
  const read = metadataReader(env, catalog);

  const metadata: Uint8Array[] = [await read({ path: await metadataLocation(table) })];
  for (;;) {
    const found = readIcebergTable(wasm, body, at, metadata);
    if ("table" in found) return { table: found.table, sources: found.files.map((path) => fileLocation(catalog, path)) };
    metadata.push(...(await Promise.all(found.read.map(read))));
  }
}

/**
 * A job's sources with each Iceberg table's data files in its place, and those tables, in order.
 * They are found once per job: what follows plans and runs from these.
 */
export async function withIcebergFiles(
  env: GraphJobEnv,
  wasm: WcolStreamWasm,
  body: string,
  sources: readonly JobSource[],
): Promise<{ sources: JobSourceLocation[]; tables: string[] }> {
  const found: JobSourceLocation[] = [];
  const tables: string[] = [];
  // One at a time: each may hold METADATA_MAX_MIB.
  for (const source of sources) {
    if (!("iceberg" in source)) {
      found.push(source);
      continue;
    }
    const { table, sources: files } = await icebergTable(env, wasm, body, source.iceberg, tables.length);
    tables.push(table);
    for (const file of files) found.push(file);
  }
  return { sources: found, tables };
}
