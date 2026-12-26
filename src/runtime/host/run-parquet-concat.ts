import { runStreamPool } from "./run-stream-pool.ts";
import { R2RangeSource, type R2RangeBucket } from "./ports/r2-read.ts";
import { ParquetUploadSink } from "./parquet-upload-sink.ts";
import type { R2MultipartSession } from "./ports/r2-write.ts";
import type { PoolWasm } from "./wasm-stream.ts";
import { untilAborted } from "../concurrency.ts";
import { WcolError } from "../error-class.ts";

/**
 * Run an opcode-11 concat program: ReadAt sources are committed shard keys in order. Aborting
 * `signal` stops it with the signal's reason, and the object it was writing is dropped.
 */
export async function runConcatProgram(options: {
  wasm: PoolWasm;
  program: Uint8Array;
  bucket: R2RangeBucket;
  sourceKeys: string[];
  outputKey: string;
  writeSession: R2MultipartSession;
  signal?: AbortSignal;
}): Promise<number> {
  const readers = options.sourceKeys.map((key) => {
    const range = new R2RangeSource(options.bucket, key);
    return (offset: number, length: number) => range.read(offset, length);
  });
  const sink = new ParquetUploadSink(options.writeSession, options.outputKey);
  try {
    await runStreamPool({
      wasm: options.wasm,
      plan: options.program,
      layout: { inputs: 0, outputs: 1 },
      signal: options.signal,
      readAt: (source, offset, length) => {
        const read = readers[source];
        if (!read) throw new WcolError("bug", `concat ReadAt source ${source} out of range (${readers.length} shards)`);
        return read(offset, length);
      },
      host: {
        writePort: sink.writePort,
        yield: () => new Promise((resolve) => setTimeout(resolve, 0)),
      },
    });
    return await untilAborted(sink.finish(), options.signal);
  } catch (error) {
    await sink.abort(error);
    throw error;
  }
}
