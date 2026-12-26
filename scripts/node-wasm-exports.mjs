/** What the node Wasm must not export, for its build and its size analysis. */

/** Planner code belongs to the coordinator Wasm; a node Wasm exporting it pulled the planner in. */
export const PLANNER_EXPORTS = ["wcol_plan_job", "wcol_plan_output_ptr"];

export function wasmExportNames(bytes) {
  return WebAssembly.Module.exports(new WebAssembly.Module(bytes)).map((entry) => entry.name);
}
