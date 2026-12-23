/** Both Workers, as `build-workers.ts` bundled them, on a local Miniflare. */

import path from "node:path";
import type { Readable } from "node:stream";
import { Miniflare } from "miniflare";
import { coordinatorOut, distDir, LOCAL_COMPATIBILITY, nodeOut } from "./build-workers.ts";

/** The bucket behind both Workers' `OUTPUT`, by the name the docs give it. */
export const BUCKET = "my-bucket";

const worker = (name: string, script: string, wasm: string) => ({
  name,
  modulesRoot: distDir,
  modules: [
    { type: "ESModule" as const, path: script },
    { type: "CompiledWasm" as const, path: path.join(distDir, wasm) },
  ],
  ...LOCAL_COMPATIBILITY,
  r2Buckets: { OUTPUT: BUCKET },
});

/** Of Miniflare's own options, those a caller sets. */
type Options = {
  readonly inspectorPort?: number;
  readonly r2Persist?: string;
  readonly handleRuntimeStdio?: (stdout: Readable, stderr: Readable) => void;
};

/** `bindings` are the coordinator's settings. */
export function localWorkers(bindings: Record<string, string>, options: Options = {}): Miniflare {
  return new Miniflare({
    ...options,
    workers: [
      {
        ...worker("wcol-coordinator", coordinatorOut, "wcol_coordinator.wasm"),
        bindings,
        durableObjects: {
          WCOL_COORDINATOR: { className: "WcolCoordinator", useSQLite: true },
          WCOL_NODE: { className: "WcolNode", scriptName: "wcol-node", useSQLite: true },
        },
      },
      {
        ...worker("wcol-node", nodeOut, "wcol_node.wasm"),
        durableObjects: {
          WCOL_NODE: { className: "WcolNode", useSQLite: true },
          // Hash scans claim their units on the job's coordinator, as in wrangler.node.toml.
          WCOL_COORDINATOR: { className: "WcolCoordinator", scriptName: "wcol-coordinator" },
        },
      },
    ],
  });
}
