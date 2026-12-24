/**
 * Build the browser demo into `dist/browser`, a folder any static server can host: the page,
 * its script, the query worker and the coordinator Wasm, which runs all of a query.
 *
 *   npm run build:coordinator-wasm && npm run build:browser && npm run serve:browser
 */

import esbuild from "esbuild";
import fs from "node:fs";
import path from "node:path";
import { ROOT } from "./harness.ts";

const browserDir = path.join(ROOT, "dist", "browser");
const WASM = "wcol_coordinator.wasm";
const wasmFile = path.join(ROOT, "rust/target/wasm32-unknown-unknown/release", WASM);

if (!fs.existsSync(wasmFile)) throw new Error(`missing ${wasmFile}: run npm run build:coordinator-wasm first`);
fs.rmSync(browserDir, { recursive: true, force: true });
fs.mkdirSync(browserDir, { recursive: true });
fs.copyFileSync(wasmFile, path.join(browserDir, WASM));
for (const file of ["index.html", "theme.css"]) fs.copyFileSync(path.join(ROOT, "src/browser", file), path.join(browserDir, file));
await esbuild.build({
  // `wcol.js` is the client alone, for other pages to import (`createWcol`).
  entryPoints: {
    page: path.join(ROOT, "src/browser/page.ts"),
    wcol: path.join(ROOT, "src/browser/client.ts"),
    worker: path.join(ROOT, "src/browser/worker.ts"),
    thread: path.join(ROOT, "src/browser/thread.ts"),
  },
  outdir: browserDir,
  bundle: true,
  format: "esm",
  platform: "browser",
  target: "es2022",
  minify: true,
  logLevel: "warning",
});

for (const name of fs.readdirSync(browserDir).sort()) {
  console.log(`${name.padEnd(24)} ${fs.statSync(path.join(browserDir, name)).size.toLocaleString().padStart(12)} bytes`);
}
