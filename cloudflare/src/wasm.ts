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
 * What this isolate has done with node Wasm: instances made, taken again, and collected once
 * dropped. Those made and not collected are memory it still has, whoever holds them.
 */
const nodeWasm = { made: 0, reused: 0, collected: 0 };
const collected = new FinalizationRegistry<void>(() => {
  nodeWasm.collected += 1;
});

export const isolateWasm = (): Readonly<typeof nodeWasm> => ({ ...nodeWasm });

/**
 * A new node Wasm instance. Module scope is shared by every Durable Object the runtime puts
 * in one isolate, so each execution on a node holds its own (`HeldNode`), never here:
 * two objects sharing one instance would share its linear memory and engine globals.
 */
export async function createNodeWasm(): Promise<WcolStreamWasm> {
  if (!nodeLoader) throw new WcolError("bug", "node wasm is not installed in this worker");
  const wasm = await nodeLoader();
  nodeWasm.made += 1;
  collected.register(wasm.memory);
  return wasm;
}

/** An instance whose memory has grown past this is not kept: it never shrinks, and the isolate has 128 MB. */
const KEPT_WASM_BYTES = 64 * 1024 * 1024;

/**
 * The instance that no execution holds, for the next one in this isolate, whichever object that
 * is on. A dropped instance's memory stays the isolate's until it is collected, and isolates that
 * ran one scan after another ran out. One at most: a second would take the room of a task's.
 */
let kept: WcolStreamWasm | null = null;

export async function takeNodeWasm(): Promise<WcolStreamWasm> {
  const wasm = kept;
  if (!wasm) return createNodeWasm();
  kept = null;
  nodeWasm.reused += 1;
  return wasm;
}

export function keepNodeWasm(wasm: WcolStreamWasm): void {
  if (wasm.memory.buffer.byteLength <= KEPT_WASM_BYTES) kept ??= wasm;
}

/** A new coordinator Wasm instance; as with `createNodeWasm`, each object holds its own (`ObjectWasm`). */
export function createCoordinatorWasm(): Promise<WcolStreamWasm> {
  if (!coordinatorLoader) throw new WcolError("bug", "coordinator wasm is not installed in this worker");
  return coordinatorLoader();
}

/** One object's Wasm instance: made on first use, used by that object only, given up by `reset`. */
export type ObjectWasm = {
  load(): Promise<WcolStreamWasm>;
  /** All that ran on the instance has ended well, so another may use it after this object. */
  ended(): void;
  reset(): void;
};

/** `keep` takes an instance that ended well; any other is dropped. */
export function objectWasm(create: () => Promise<WcolStreamWasm>, keep: (wasm: WcolStreamWasm) => void = () => undefined): ObjectWasm {
  let instance: Promise<WcolStreamWasm> | null = null;
  let reusable = false;
  return {
    load: () => (instance ??= create()),
    ended: () => {
      reusable = true;
    },
    reset: () => {
      if (reusable) void instance?.then(keep);
      instance = null;
      reusable = false;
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
