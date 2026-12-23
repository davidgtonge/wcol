/**
 * Build the browser demo into `dist/browser`, a folder any static server can host: the page,
 * its script, the query worker and the two Wasm modules `npm run build:wasm` wrote.
 *
 *   npm run build:wasm && npm run build:browser && npm run serve:browser
 */

import esbuild from "esbuild";
import fs from "node:fs";
import path from "node:path";
import { ROOT } from "./harness.ts";

const browserDir = path.join(ROOT, "dist", "browser");
const wasmDir = path.join(ROOT, "rust/target/wasm32-unknown-unknown/release");
const WASM = ["wcol_coordinator.wasm", "wcol_node.wasm"];

fs.rmSync(browserDir, { recursive: true, force: true });
fs.mkdirSync(browserDir, { recursive: true });
for (const name of WASM) {
  const file = path.join(wasmDir, name);
  if (!fs.existsSync(file)) throw new Error(`missing ${file}: run npm run build:wasm first`);
  fs.copyFileSync(file, path.join(browserDir, name));
}
for (const file of ["index.html", "theme.css"]) fs.copyFileSync(path.join(ROOT, "src/browser", file), path.join(browserDir, file));
await esbuild.build({
  // `wcol.js` is the client alone, for other pages to import (`createWcol`).
  entryPoints: {
    page: path.join(ROOT, "src/browser/page.ts"),
    wcol: path.join(ROOT, "src/browser/client.ts"),
    worker: path.join(ROOT, "src/browser/worker.ts"),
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
