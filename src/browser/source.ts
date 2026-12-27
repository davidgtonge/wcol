/**
 * A query's Parquet source in a browser: a file the page holds, read by slicing it, or a URL,
 * read with HTTP range requests. Each read asks for exactly its bytes. The worker keeps the
 * footers of URLs whose version it can name between queries.
 */

import type { QuerySource } from "../runtime/coordinator/job-flow.ts";
import { readParquetFooter } from "../runtime/coordinator/plan-dispatch.ts";
import { classOfStatus, messageOf, WcolError } from "../runtime/error-class.ts";

/** The footer bytes a worker keeps: full hits' footer is 2.4 MB. */
export const FOOTER_CACHE_BYTES = 32 * 1024 * 1024;

/**
 * Footers kept between queries by their sources' versions, so that a warm query of a URL reads
 * none; the planner still parses each, in the query's own coordinator instance. At most
 * `maxBytes` are kept, the oldest going first. A file names no version: two picked files may
 * share a name, size and time, and its footer is a local read.
 */
export function footerCache(maxBytes: number): (source: QuerySource) => Promise<Uint8Array> {
  const kept = new Map<string, Uint8Array>();
  let held = 0;
  return async (source) => {
    const version = source.version;
    const hit = version === undefined ? undefined : kept.get(version);
    if (hit) return hit;
    const footer = await readParquetFooter(source.read, source.size);
    if (version === undefined || footer.byteLength > maxBytes) return footer;
    for (const [old, bytes] of kept) {
      if (held + footer.byteLength <= maxBytes) break;
      kept.delete(old);
      held -= bytes.byteLength;
    }
    kept.set(version, footer);
    held += footer.byteLength;
    return footer;
  };
}

/** `source`, counting its reads. */
export function counted(source: QuerySource): QuerySource & { reads(): number; bytes(): number } {
  let reads = 0;
  let bytes = 0;
  return {
    size: source.size,
    version: source.version,
    fresh: source.fresh,
    read: async (offset, length) => {
      const out = await source.read(offset, length);
      reads += 1;
      bytes += out.byteLength;
      return out;
    },
    reads: () => reads,
    bytes: () => bytes,
  };
}

/** A dropped or picked file: each read slices it, so the file is never read whole. */
export function blobSource(blob: Blob): QuerySource {
  return {
    size: blob.size,
    fresh: true,
    read: async (offset, length) => new Uint8Array(await blob.slice(offset, offset + length).arrayBuffer()),
  };
}

/**
 * A Parquet file at `url`, read with `Range` requests. Its server must answer them with 206
 * Partial Content and, from another origin, allow this page with CORS; both are checked here
 * with an error that says which is missing. Its version is its size and strong `ETag`, where
 * the server exposes one: a weak one may name other bytes. A read that is of another version
 * than the file was opened at fails: with the first's footer or columns it would give wrong rows.
 */
export async function urlSource(url: string): Promise<QuerySource> {
  const opened = await urlHead(url);
  const { size, etag } = opened;
  return {
    size,
    version: etag === undefined ? undefined : `${size} ${etag} ${url}`,
    fresh: true,
    read: async (offset, length) => {
      const response = await rangeFetch(url, offset, offset + length - 1, opened);
      const bytes = new Uint8Array(await response.arrayBuffer());
      if (bytes.byteLength !== length) {
        throw new WcolError("refused", `${url} sent ${bytes.byteLength} bytes for a ${length}-byte range at ${offset}`);
      }
      return bytes;
    },
  };
}

/** A file as it was opened: its size, and its strong `ETag` if its server exposes one. */
type FileVersion = { readonly size: number; readonly etag: string | undefined };

const strongEtag = (response: Response): string | undefined => response.headers.get("ETag")?.match(/^"[^"]*"$/)?.[0];

/** The whole file's size, which reaches a page from another origin only if the server exposes `Content-Range`. */
function totalSize(response: Response): number | undefined {
  const total = /\/(\d+)\s*$/.exec(response.headers.get("Content-Range") ?? "");
  return total ? Number(total[1]) : undefined;
}

/**
 * Whether `response`, to a range of the file `opened`, shows that the file is another now. One
 * without the `ETag` that `opened` has counts: a server may call a file it has just written weak.
 * 416 does too, as every range asked for lies inside the size it was opened at.
 */
function isChanged(opened: FileVersion, response: Response): boolean {
  if (response.status === 416) return true;
  if (response.status !== 206) return false;
  return (totalSize(response) ?? opened.size) !== opened.size || (opened.etag !== undefined && strongEtag(response) !== opened.etag);
}

/**
 * The file's size, from the first byte's `Content-Range`, else a HEAD's `Content-Length`, and
 * its strong `ETag`, from the range's answer as every read's is compared with it.
 */
async function urlHead(url: string): Promise<FileVersion> {
  const first = await rangeFetch(url, 0, 0);
  await first.body?.cancel();
  const etag = strongEtag(first);
  const total = totalSize(first);
  if (total !== undefined) return { size: total, etag };
  // Asked for as a range, the size is the file's own: a plain HEAD may give its gzipped size.
  const head = await explainedFetch(url, { method: "HEAD", headers: { Range: "bytes=0-" } });
  const length = Number(head.headers.get("Content-Length"));
  if (!head.ok || !Number.isSafeInteger(length) || length <= 0) {
    // A server that is failing may yet say the size; one that answers and does not is not read.
    const errorClass = !head.ok && classOfStatus(head.status) === "retryable" ? "retryable" : "refused";
    throw new WcolError(
      errorClass,
      `${url} gives no file size: it must expose Content-Range on range requests, or answer HEAD with Content-Length`,
    );
  }
  return { size: length, etag };
}

/**
 * `bytes=start-end` of `url`, which must answer 206; a server that sends the whole file is cut off.
 * Not through the HTTP cache: Chrome's locks its one entry for a URL until a request's headers
 * come, so a scan's reads would go out one at a time. A repeated query reads its bytes again.
 *
 * It must be of the file `opened`, if one is. The versions are compared here: `If-Match` would
 * have the server do it, but from another origin a browser asks leave for that header first.
 */
async function rangeFetch(url: string, start: number, end: number, opened?: FileVersion): Promise<Response> {
  const abort = new AbortController();
  const response = await explainedFetch(url, { headers: { Range: `bytes=${start}-${end}` }, cache: "no-store", signal: abort.signal });
  const changed = opened !== undefined && isChanged(opened, response);
  if (response.status === 206 && !changed) return response;
  abort.abort();
  // `retryable`, as Rust's client says (`changed` in `rust/wcol-remote/src/client.rs`), and not
  // `bad_input` as `HttpRangeSource` does: a query asked again opens the file anew and plans on
  // what it finds, where a job's next attempt reads against the version its plan pinned.
  if (changed) throw new WcolError("retryable", `${url} changed while the query read it: run the query again`);
  if (response.status === 200) {
    throw new WcolError("refused", `${url} answered a range request with the whole file (200): its server must answer Range requests with 206`);
  }
  throw new WcolError(classOfStatus(response.status), `${url} answered ${response.status} ${response.statusText} to a range request`);
}

/** `fetch`, whose network errors say what a browser hides: CORS refusals look like them. */
async function explainedFetch(url: string, init: RequestInit): Promise<Response> {
  try {
    return await fetch(url, init);
  } catch (error) {
    throw new WcolError("retryable",
      `could not fetch ${url} (${messageOf(error)}): ` +
        "from another origin its server must allow this page with CORS (Access-Control-Allow-Origin), " +
        "and expose Content-Range",
      { cause: error },
    );
  }
}
