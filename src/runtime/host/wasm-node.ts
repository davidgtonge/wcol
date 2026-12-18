/**
 * Node's entry to the Wasm: the release builds of `npm run build:wasm`, read from this
 * checkout's `rust/target` (or `WCOL_NODE_WASM_FILE` for the node module).
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { COORDINATOR_SLOT } from "../coordinator/execution-graph.ts";
import { instantiateWasm } from "./wasm.ts";
import type { WcolStreamWasm } from "./wasm-stream.ts";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../..");
const bytesByFile = new Map<string, Uint8Array>();

function releaseBytes(fileName: "wcol_node.wasm" | "wcol_coordinator.wasm"): Uint8Array {
  const cached = bytesByFile.get(fileName);
  if (cached) return cached;
  const override = fileName === "wcol_node.wasm" ? process.env.WCOL_NODE_WASM_FILE : undefined;
  const file = override ?? path.join(ROOT, "rust/target/wasm32-unknown-unknown/release", fileName);
  if (!fs.existsSync(file)) throw new Error(`missing ${override ? `WCOL_NODE_WASM_FILE ${file}` : file}`);
  const bytes = fs.readFileSync(file);
  bytesByFile.set(fileName, bytes);
  return bytes;
}

let nodeWasm: Promise<WcolStreamWasm> | null = null;
let coordinatorWasm: Promise<WcolStreamWasm> | null = null;

/** One shared node module instance. */
export function loadNodeWasm(): Promise<WcolStreamWasm> {
  nodeWasm ??= instantiateWasm(releaseBytes("wcol_node.wasm"));
  return nodeWasm;
}

/**
 * A fresh node module instance (one isolate). Spill boundary counters and linear memory are
 * per instance; concurrent reducers must not share one.
 */
export function instantiateNodeWasm(): Promise<WcolStreamWasm> {
  return instantiateWasm(releaseBytes("wcol_node.wasm"));
}

/** One shared coordinator module instance: the planner and the stream pool. */
export function loadCoordinatorWasm(): Promise<WcolStreamWasm> {
  coordinatorWasm ??= instantiateWasm(releaseBytes("wcol_coordinator.wasm"));
  return coordinatorWasm;
}

/**
 * A slot's Wasm, as Cloudflare places it: the coordinator module on the coordinator's own slot,
 * a fresh node instance on every other (each its own Durable Object).
 */
export function slotWasm(slot: number): Promise<WcolStreamWasm> {
  return slot === COORDINATOR_SLOT ? loadCoordinatorWasm() : instantiateNodeWasm();
}
