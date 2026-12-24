/**
 * A scan's side of run-time balancing: it asks for its next unit as a read of a source no file
 * has, and whoever holds the queues answers (`coordinator/unit-claims.ts`).
 */

import type { SourceReadAt } from "./stream-pool.ts";

/** The Wasm scan's ReadAt source for "next unit": four bytes come back, the unit id. */
export const CLAIM_SOURCE = 0xffff;
/** The answer when no unit is left for this scan. */
export const NO_UNIT = 0xffff_ffff;

/** A scan's ReadAt: "next unit" goes to `next`, every other read to `read`. */
export function claimingReadAt(
  read: SourceReadAt,
  next: () => Promise<number | null> | number | null,
): (...args: Parameters<SourceReadAt>) => Promise<Uint8Array> {
  return async (source, offset, length) => {
    if (source !== CLAIM_SOURCE) return read(source, offset, length);
    const answer = new Uint8Array(4);
    new DataView(answer.buffer).setUint32(0, (await next()) ?? NO_UNIT, true);
    return answer;
  };
}
