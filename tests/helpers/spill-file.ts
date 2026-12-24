/** A browser query's spill file on Node's disk, under the browser's rules: appended to, read back, deleted. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { SpillFile } from "../../src/browser/spill.ts";

export async function openNodeSpillFile(): Promise<SpillFile> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-browser-spill-"));
  const fd = fs.openSync(path.join(dir, "spill"), "w+");
  return {
    read: (into, { at }) => fs.readSync(fd, into, 0, into.byteLength, at),
    write: (bytes, { at }) => fs.writeSync(fd, bytes, 0, bytes.byteLength, at),
    remove: async () => {
      fs.closeSync(fd);
      fs.rmSync(dir, { recursive: true });
    },
  };
}
