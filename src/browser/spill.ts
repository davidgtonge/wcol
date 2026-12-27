/**
 * Where a browser's query spills what does not fit in its memory: one file of the browser's
 * private storage for the page's origin (OPFS), which the query appends its runs to and reads
 * them back from. It is opened at the first spill and deleted as the query ends. A worker
 * stopped before that leaves its file behind, which the next worker deletes.
 */

import type { SpillBucket } from "../runtime/host/ports/r2-bucket.ts";
import { WcolError } from "../runtime/error-class.ts";

/** An open file, as the browser's `FileSystemSyncAccessHandle` is one: only a worker may have it. */
export type SpillFile = {
  read(into: Uint8Array, options: { at: number }): number;
  write(bytes: Uint8Array, options: { at: number }): number;
  /** Close and delete it. */
  remove(): Promise<void>;
};

export type QuerySpill = {
  bucket: SpillBucket;
  bytesWritten(): number;
  /** Delete the file, if the query spilled at all. */
  end(): Promise<void>;
};

type Extent = { at: number; length: number };

/** A query's spill runs in the file `open` gives, each a list of the extents its parts went to. */
export function querySpill(open: () => Promise<SpillFile>): QuerySpill {
  const runs = new Map<string, Extent[]>();
  let opened: Promise<SpillFile> | undefined;
  let end = 0;
  const append = async (bytes: Uint8Array): Promise<Extent> => {
    const file = await (opened ??= open());
    const extent = { at: end, length: bytes.byteLength };
    const written = file.write(bytes, { at: extent.at });
    if (written !== extent.length) throw new WcolError("retryable", `the spill file took ${written} of ${extent.length} bytes`);
    end += written;
    return extent;
  };
  const read = async (extents: readonly Extent[], offset: number, length: number): Promise<Uint8Array<ArrayBuffer>> => {
    const file = await (opened ??= open());
    const end = extents.reduce((sum, extent) => sum + extent.length, 0);
    const out = new Uint8Array(Math.max(0, Math.min(length, end - offset)));
    let start = 0;
    let filled = 0;
    for (const extent of extents) {
      const from = offset + filled - start;
      if (filled < out.length && from < extent.length) {
        const wanted = Math.min(out.length - filled, extent.length - from);
        const got = file.read(out.subarray(filled, filled + wanted), { at: extent.at + from });
        if (got !== wanted) throw new WcolError("retryable", `the spill file gave ${got} of ${wanted} bytes`);
        filled += wanted;
      }
      start += extent.length;
    }
    return out;
  };
  return {
    bucket: {
      put: async (key, bytes) => {
        runs.set(key, [await append(bytes)]);
      },
      createMultipartUpload: async (key) => {
        const parts = new Map<number, Extent>();
        return {
          uploadPart: async (partNumber, bytes) => {
            parts.set(partNumber, await append(bytes));
            return { partNumber, etag: "" };
          },
          complete: async (uploaded) => {
            runs.set(key, uploaded.map(({ partNumber }) => {
              const part = parts.get(partNumber);
              if (!part) throw new WcolError("bug", `part ${partNumber} of the spill run ${key} was never written`);
              return part;
            }));
          },
          // Its bytes go with the file.
          abort: async () => {},
        };
      },
      get: async (key, { range }) => {
        const extents = runs.get(key);
        if (!extents) return null;
        const bytes = await read(extents, range.offset, range.length);
        return { arrayBuffer: async () => bytes.buffer };
      },
    },
    bytesWritten: () => end,
    end: async () => {
      // One that did not open has failed the query already.
      await (await opened?.catch(() => undefined))?.remove();
    },
  };
}

/** The directory of the origin's private storage that holds only spill files. */
const DIRECTORY = "wcol-spill";

/** `createSyncAccessHandle` is a worker's alone, so TypeScript's DOM library, a page's, lacks it. */
type SyncFileHandle = FileSystemFileHandle & {
  createSyncAccessHandle(): Promise<Pick<SpillFile, "read" | "write"> & { close(): void }>;
};

/** Whether a spill file opens here: not in a page served over plain HTTP, nor in some browsers'
 * private windows, a few of which have the storage's directory but open no file in it. */
export async function hasPrivateStorage(): Promise<boolean> {
  return openSpillFile().then((file) => file.remove()).then(() => true, () => false);
}

/** The spill file of a page without private storage: why its query cannot go on. */
export async function noPrivateStorage(cause?: unknown): Promise<never> {
  throw new WcolError("refused", "the query needs more than its memory, and this page has no private storage to spill to: serve it over HTTPS and outside a private window, or raise the memory budget", { cause });
}

/** A new spill file in the browser's private storage, refused where the page has none. */
export async function openSpillFile(): Promise<SpillFile> {
  if (!navigator.storage?.getDirectory) return noPrivateStorage();
  const root = await navigator.storage.getDirectory().catch(noPrivateStorage);
  // Under the lock, `deleteLeftSpill` does not see a file that is not open yet.
  return navigator.locks.request(DIRECTORY, async () => {
    const directory = await root.getDirectoryHandle(DIRECTORY, { create: true });
    const name = crypto.randomUUID();
    const created = (await directory.getFileHandle(name, { create: true })) as SyncFileHandle;
    const file = await created.createSyncAccessHandle().catch(async (error: unknown) => {
      await directory.removeEntry(name);
      return noPrivateStorage(error);
    });
    return {
      read: (into, options) => file.read(into, options),
      write: (bytes, options) => file.write(bytes, options),
      remove: async () => {
        file.close();
        await directory.removeEntry(name);
      },
    };
  });
}

/** Delete the spill files of workers that were stopped: the browser refuses to delete an open one. */
export async function deleteLeftSpill(): Promise<void> {
  if (!navigator.storage?.getDirectory) return;
  const root = await navigator.storage.getDirectory();
  await navigator.locks.request(DIRECTORY, async () => {
    const directory = await root.getDirectoryHandle(DIRECTORY, { create: true });
    for await (const name of directory.keys()) {
      await directory.removeEntry(name).catch((error: unknown) => {
        if (!(error instanceof DOMException && error.name === "NoModificationAllowedError")) throw error;
      });
    }
  });
}
