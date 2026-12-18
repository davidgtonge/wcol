/**
 * A scan's edges: every partition stream the scan opens reaches its consumer through a bounded
 * pipe, so the scan's Wasm never waits on how its consumer is reached (an RPC on Cloudflare, a
 * latch in this process). A scan that waited on an unread RPC body while its reducer sat in
 * sync Wasm deadlocked; the pipe takes the bytes while the send is in flight or the consumer
 * is busy.
 */
import { type BoundedBytePipe, createBoundedBytePipe } from "./ports/rpc.ts";
import { createSharedBytePool, type SharedBytePool } from "./shared-byte-pool.ts";
import { pumpReadableToWriter } from "./pool-streams.ts";

/**
 * JS buffering one scan may hold across all its pipes, shared rather than split. Split evenly,
 * 64 partitions got 128 KiB each: whenever one reducer stopped reading (a sync spill), its pipe
 * filled at once and the whole scan stalled on that one port while the other reducers sat
 * idle. On Q33 that was most of each scan's time. Shared, a stalled partition absorbs up to
 * `SCAN_PIPE_CAP_BYTES` while the others keep flowing, and the pool bounds the total. (A fixed
 * 2 MiB per pipe was once 128 MiB, the whole isolate.)
 */
const SCAN_PIPE_BUDGET_BYTES = 16 * 1024 * 1024;
const SCAN_PIPE_CAP_BYTES = 2 * 1024 * 1024;

export type ScanEdges = {
  /** The scan pool's `onPartitionStream`: pipe `body` and send the pipe on. */
  open(partition: number, body: ReadableStream<Uint8Array>): void;
  /** Every send and pump settled; rejects with the first failure. */
  settled(): Promise<void>;
  /** Partitions opened, in the order they opened. */
  opened(): number[];
  /** Bytes each opened partition sent, by partition. */
  partitionBytes(): Record<number, number>;
  /** The bytes buffered in this scan's pipes. */
  readonly pool: SharedBytePool;
};

/**
 * `send` hands a partition's stream to its consumer. A failed send or pump aborts `scan`: a
 * refused edge must fail the scan now, or its pipe fills, the scan pool blocks on that port and
 * the failure is never reached. An aborted `scan` cuts every pipe, so a pump waiting for pool
 * bytes held by a dead edge wakes, and no edge is left open to hold its consumer.
 */
export function createScanEdges(
  owner: string,
  scan: AbortController,
  send: (partition: number, stream: ReadableStream<Uint8Array>) => Promise<void>,
): ScanEdges {
  const pool = createSharedBytePool(SCAN_PIPE_BUDGET_BYTES);
  const pipes: { partition: number; pipe: BoundedBytePipe }[] = [];
  const pending: Promise<void>[] = [];
  const watch = (work: Promise<void>): void => {
    const watched = work.catch((error: unknown) => {
      scan.abort(error);
      throw error;
    });
    // Observed here; `settled` reports it.
    watched.catch(() => undefined);
    pending.push(watched);
  };
  const cut = () => {
    pool.abort(scan.signal.reason);
    for (const { pipe } of pipes) pipe.abort(scan.signal.reason);
  };
  if (scan.signal.aborted) cut();
  else scan.signal.addEventListener("abort", cut, { once: true });
  return {
    open(partition, body) {
      const pipe = createBoundedBytePipe({ maxBufferedBytes: SCAN_PIPE_CAP_BYTES, pool, owner: `${owner}-p${partition}` });
      pipes.push({ partition, pipe });
      watch(send(partition, pipe.readable));
      watch(pumpReadableToWriter(body, pipe.writable.getWriter()));
    },
    settled: async () => {
      await Promise.all(pending);
    },
    opened: () => pipes.map((item) => item.partition),
    partitionBytes: () => Object.fromEntries(pipes.map(({ partition, pipe }) => [partition, pipe.metrics().bytesWritten])),
    pool,
  };
}
