/**
 * Node's entry to the Wasm: the release builds of `npm run build:wasm`, read from this
 * checkout's `rust/target` (or `WCOL_NODE_WASM_FILE` for the node module).
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { COORDINATOR_SLOT } from "../execution-graph.ts";
import { instantiateWasm } from "./wasm.ts";
import type { WcolStreamWasm } from "./wasm-stream.ts";
import { WcolError } from "../error-class.ts";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../..");
// Only compiled modules are cached, never an instance: an instance's linear memory never
// shrinks, and it keeps a job's state (the last error, the plan and result outputs) after it.
const modules = new Map<string, Promise<WebAssembly.Module>>();

/** A release build, compiled once: every instance after the first only instantiates. */
function releaseModule(fileName: "wcol_node.wasm" | "wcol_coordinator.wasm"): Promise<WebAssembly.Module> {
  const cached = modules.get(fileName);
  if (cached) return cached;
  const override = fileName === "wcol_node.wasm" ? process.env.WCOL_NODE_WASM_FILE : undefined;
  const file = override ?? path.join(ROOT, "rust/target/wasm32-unknown-unknown/release", fileName);
  if (!fs.existsSync(file)) throw new WcolError("bug", `missing ${override ? `WCOL_NODE_WASM_FILE ${file}` : file}`);
  const compiled = WebAssembly.compile(fs.readFileSync(file));
  modules.set(fileName, compiled);
  return compiled;
}

/** A fresh node module instance: a node's tasks, without the planner. */
export function instantiateNodeWasm(): Promise<WcolStreamWasm> {
  return releaseModule("wcol_node.wasm").then(instantiateWasm);
}

/** A fresh coordinator module instance: the planner, and the coordinator slot's tasks. */
export function instantiateCoordinatorWasm(): Promise<WcolStreamWasm> {
  return releaseModule("wcol_coordinator.wasm").then(instantiateWasm);
}

/**
 * A slot's Wasm, as Cloudflare places it: the coordinator module on the coordinator's own slot,
 * the node module on every other (each its own Durable Object).
 */
export function slotWasm(slot: number): Promise<WcolStreamWasm> {
  return slot === COORDINATOR_SLOT ? instantiateCoordinatorWasm() : instantiateNodeWasm();
}
