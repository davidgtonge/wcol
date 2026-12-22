/**
 * The host's own buffer for each of a task's `ports` streams: a fixed total split across them,
 * so widening a job to more scans shrinks each buffer instead of growing the isolate's memory.
 * A size is a power of two between a floor and a ceiling. The pool's slots are split alike, in
 * Rust (`wcol-exec/src/transport/port_budget.rs`), where the planner counts them.
 */

const KiB = 1024;

export type PortBudget = { readonly totalBytes: number; readonly minBytes: number; readonly maxBytes: number };

/**
 * A reducer's read-ahead on each scan edge, in front of its input slot. The RPC body arrives
 * in 4 KiB chunks; unbuffered, an edge moved about a chunk per round trip. Buffered at
 * 64 KiB, Q33 reducers took in 15 MB/s instead of 9.
 */
export const EDGE_READ_AHEAD: PortBudget = { totalBytes: 4096 * KiB, minBytes: 16 * KiB, maxBytes: 64 * KiB };

export function portBytes(budget: PortBudget, ports: number): number {
  const share = budget.totalBytes / Math.max(1, ports);
  const pow2 = 2 ** Math.floor(Math.log2(Math.max(1, share)));
  return Math.min(budget.maxBytes, Math.max(budget.minBytes, pow2));
}
