/**
 * Serve the browser demo (`npm run build:browser`) on localhost: `dist/browser` at `/`, and
 * this checkout's `data/` at `/data/`, so the page can read the sample by URL. Answers Range
 * requests with 206, as a URL source needs, and allows any origin to read with them.
 *
 *   npm run serve:browser [-- port]
 */

import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { ROOT } from "./harness.ts";

const browserDir = path.join(ROOT, "dist", "browser");

/** Files under `dir`, served at URL paths that start with `prefix`. */
export type Root = { prefix: string; dir: string };

const TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".wasm": "application/wasm",
  ".parquet": "application/vnd.apache.parquet",
};

/** The file `pathname` names under one of `roots`, or undefined; never outside them. */
function fileOf(roots: readonly Root[], pathname: string): string | undefined {
  const root = roots.find((r) => pathname.startsWith(r.prefix));
  if (!root) return undefined;
  const relative = decodeURIComponent(pathname.slice(root.prefix.length)) || "index.html";
  const file = path.resolve(root.dir, relative);
  if (!file.startsWith(root.dir + path.sep)) return undefined;
  return fs.existsSync(file) && fs.statSync(file).isFile() ? file : undefined;
}

/** `bytes=a-b`, `bytes=a-` or `bytes=-n` of a `size`-byte file, or undefined if unsatisfiable. */
function rangeOf(header: string, size: number): { start: number; end: number } | undefined {
  const match = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
  if (!match || (match[1] === "" && match[2] === "")) return undefined;
  const suffix = match[1] === "";
  const start = suffix ? Math.max(0, size - Number(match[2])) : Number(match[1]);
  const end = suffix || match[2] === "" ? size - 1 : Math.min(Number(match[2]), size - 1);
  return start <= end && start < size ? { start, end } : undefined;
}

/** A static server for `roots` (first prefix that matches wins) that answers Range requests. */
export function rangeServer(roots: readonly Root[]): http.Server {
  return http.createServer((request, response) => {
    response.setHeader("Access-Control-Allow-Origin", "*");
    response.setHeader("Access-Control-Allow-Headers", "Range");
    response.setHeader("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges, ETag");
    response.setHeader("Cache-Control", "no-store");
    if (request.method === "OPTIONS") {
      response.writeHead(204).end();
      return;
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      response.writeHead(405).end();
      return;
    }
    const file = fileOf(roots, new URL(request.url ?? "/", "http://localhost").pathname);
    if (!file) {
      response.writeHead(404).end("not found");
      return;
    }
    const { size, ino, mtimeMs } = fs.statSync(file);
    response.setHeader("Accept-Ranges", "bytes");
    // The file's version, which the worker keeps its footer under.
    response.setHeader("ETag", `"${ino}-${size}-${mtimeMs}"`);
    response.setHeader("Content-Type", TYPES[path.extname(file)] ?? "application/octet-stream");
    const header = request.headers.range;
    const range = header === undefined ? { start: 0, end: size - 1 } : rangeOf(header, size);
    if (!range) {
      response.writeHead(416, { "Content-Range": `bytes */${size}` }).end();
      return;
    }
    response.writeHead(header === undefined ? 200 : 206, {
      "Content-Length": String(size === 0 ? 0 : range.end - range.start + 1),
      ...(header === undefined ? {} : { "Content-Range": `bytes ${range.start}-${range.end}/${size}` }),
    });
    if (request.method === "HEAD" || size === 0) {
      response.end();
      return;
    }
    fs.createReadStream(file, range).pipe(response);
  });
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const port = Number(process.argv[2] ?? 8790);
  const roots = [
    { prefix: "/data/", dir: path.join(ROOT, "data") },
    { prefix: "/", dir: browserDir },
  ];
  rangeServer(roots).listen(port, "127.0.0.1", () => {
    console.log(`serving ${path.relative(ROOT, browserDir)} at http://localhost:${port}/ (data/ at /data/)`);
  });
}
