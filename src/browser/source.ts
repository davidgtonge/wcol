/**
 * A query's Parquet source in a browser: a file the page holds, read by slicing it, or a URL,
 * read with HTTP range requests. Each read asks for exactly its bytes.
 */

import type { QuerySource } from "../runtime/coordinator/job-flow.ts";

/** A dropped or picked file: each read slices it, so the file is never read whole. */
export function blobSource(blob: Blob): QuerySource {
  return {
    size: blob.size,
    read: async (offset, length) => new Uint8Array(await blob.slice(offset, offset + length).arrayBuffer()),
  };
}

/**
 * A Parquet file at `url`, read with `Range` requests. Its server must answer them with 206
 * Partial Content and, from another origin, allow this page with CORS; both are checked here
 * with an error that says which is missing.
 */
export async function urlSource(url: string): Promise<QuerySource> {
  const size = await urlSize(url);
  return {
    size,
    read: async (offset, length) => {
      const response = await rangeFetch(url, offset, offset + length - 1);
      const bytes = new Uint8Array(await response.arrayBuffer());
      if (bytes.byteLength !== length) {
        throw new Error(`${url} sent ${bytes.byteLength} bytes for a ${length}-byte range at ${offset}`);
      }
      return bytes;
    },
  };
}

/** The file's size: from the first byte's `Content-Range`, else a HEAD's `Content-Length`. */
async function urlSize(url: string): Promise<number> {
  const first = await rangeFetch(url, 0, 0);
  await first.body?.cancel();
  // `Content-Range` reaches a page from another origin only if the server exposes it.
  const total = /\/(\d+)\s*$/.exec(first.headers.get("Content-Range") ?? "");
  if (total) return Number(total[1]);
  const head = await explainedFetch(url, { method: "HEAD" });
  const length = Number(head.headers.get("Content-Length"));
  if (!head.ok || !Number.isSafeInteger(length) || length <= 0) {
    throw new Error(
      `${url} gives no file size: it must expose Content-Range on range requests, or answer HEAD with Content-Length`,
    );
  }
  return length;
}

/** `bytes=start-end` of `url`, which must answer 206; a server that sends the whole file is cut off. */
async function rangeFetch(url: string, start: number, end: number): Promise<Response> {
  const abort = new AbortController();
  const response = await explainedFetch(url, { headers: { Range: `bytes=${start}-${end}` }, signal: abort.signal });
  if (response.status === 206) return response;
  abort.abort();
  if (response.status === 200) {
    throw new Error(`${url} answered a range request with the whole file (200): its server must answer Range requests with 206`);
  }
  throw new Error(`${url} answered ${response.status} ${response.statusText} to a range request`);
}

/** `fetch`, whose network errors say what a browser hides: CORS refusals look like them. */
async function explainedFetch(url: string, init: RequestInit): Promise<Response> {
  try {
    return await fetch(url, init);
  } catch (error) {
    throw new Error(
      `could not fetch ${url} (${error instanceof Error ? error.message : String(error)}): ` +
        "from another origin its server must allow this page with CORS (Access-Control-Allow-Origin), " +
        "and expose Content-Range",
      { cause: error },
    );
  }
}
