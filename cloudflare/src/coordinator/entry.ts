import coordinatorModule from "./wcol_coordinator.wasm";
import { installCoordinatorWasm, instantiateWorkerWasm } from "../wasm.ts";

// The bundled module is compiled once per isolate; each coordinator object instantiates its own.
installCoordinatorWasm(() => instantiateWorkerWasm(coordinatorModule, "coordinator"));

export { WcolCoordinator } from "../worker.ts";
export { default } from "../worker.ts";
