import fs from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";

/** A stream that yields `chunks` one per pull, then closes. */
export function readableFrom(chunks: readonly Uint8Array[]): ReadableStream<Uint8Array> {
  let index = 0;
  return new ReadableStream({
    pull(controller) {
      const chunk = chunks[index];
      if (chunk === undefined) {
        controller.close();
        return;
      }
      controller.enqueue(chunk);
      index += 1;
    },
  });
}

/** Every chunk of `stream`, read to its end, `pauseMs` before each read when given. */
export async function chunksOf(stream: ReadableStream<Uint8Array>, pauseMs?: number): Promise<Uint8Array[]> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  for (;;) {
    if (pauseMs !== undefined) await sleep(pauseMs);
    const { done, value } = await reader.read();
    if (done) return chunks;
    chunks.push(value);
  }
}

/** Range reads of a local file, each opening and closing its own handle. */
export function fileRangeReader(file: string): (offset: number, length: number) => Promise<Uint8Array> {
  return async (offset, length) => {
    const fh = await fs.promises.open(file, "r");
    try {
      const out = new Uint8Array(length);
      await fh.read(out, 0, length, offset);
      return out;
    } finally {
      await fh.close();
    }
  };
}

/** Write `totalBytes` of a deterministic byte pattern in `chunkSize` chunks, then close. */
export async function pumpSyntheticBytes(
  writable: WritableStream<Uint8Array>,
  totalBytes: number,
  chunkSize: number,
): Promise<void> {
  const writer = writable.getWriter();
  let sent = 0;
  try {
    while (sent < totalBytes) {
      const n = Math.min(chunkSize, totalBytes - sent);
      const chunk = new Uint8Array(n);
      for (let i = 0; i < n; i++) chunk[i] = (sent + i) & 0xff;
      await writer.write(chunk);
      sent += n;
    }
    await writer.close();
  } finally {
    writer.releaseLock();
  }
}
