/**
 * Worker Wasm registry. Each entry installs its own module so the node bundle
 * does not contain the coordinator planner, and the other way around.
 */

import { instantiateWasm } from "../../src/runtime/host/wasm.ts";
import type { WcolStreamWasm } from "../../src/runtime/host/wasm-stream.ts";
import { WcolError } from "../../src/runtime/error-class.ts";

type WasmLoader = () => Promise<WcolStreamWasm>;

let nodeLoader: WasmLoader | null = null;
let coordinatorLoader: WasmLoader | null = null;

/** Called from the node Worker entry before any request. */
export function installNodeWasm(loader: WasmLoader): void {
  nodeLoader = loader;
}

/** Called from the coordinator Worker entry before any request. */
export function installCoordinatorWasm(loader: WasmLoader): void {
  coordinatorLoader = loader;
}

/**
 * A new node Wasm instance. Module scope is shared by every Durable Object the runtime puts
 * in one isolate, so the instance is cached per object (`NodeSessionLease`), never here:
 * two objects sharing one instance would share its linear memory and engine globals.
 */
export function createNodeWasm(): Promise<WcolStreamWasm> {
  if (!nodeLoader) throw new WcolError("bug", "node wasm is not installed in this worker");
  return nodeLoader();
}

/** A new coordinator Wasm instance; as with `createNodeWasm`, each object holds its own (`ObjectWasm`). */
export function createCoordinatorWasm(): Promise<WcolStreamWasm> {
  if (!coordinatorLoader) throw new WcolError("bug", "coordinator wasm is not installed in this worker");
  return coordinatorLoader();
}

/** One object's Wasm instance: made on first use, used by that object only, dropped by `reset`. */
export type ObjectWasm = { load(): Promise<WcolStreamWasm>; reset(): void };

export function objectWasm(create: () => Promise<WcolStreamWasm>): ObjectWasm {
  let instance: Promise<WcolStreamWasm> | null = null;
  return {
    load: () => (instance ??= create()),
    reset: () => {
      instance = null;
    },
  };
}

/** Instantiate one bundled module and check the exports that role is allowed to have. */
export async function instantiateWorkerWasm(
  wasmModule: WebAssembly.Module,
  role: "node" | "coordinator",
): Promise<WcolStreamWasm> {
  const exports = await instantiateWasm(wasmModule);
  if (!exports.wcs_sp_open_graph) {
    throw new WcolError("bug", `${role} wasm is missing wcs_sp_open_graph`);
  }
  if (role === "node" && exports.wcol_plan_job) {
    throw new WcolError("bug", "node wasm must not export the planner");
  }
  if (role === "coordinator" && !exports.wcol_plan_job) {
    throw new WcolError("bug", "coordinator wasm is missing the planner exports");
  }
  return exports;
}
