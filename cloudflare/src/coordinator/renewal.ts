/**
 * Lease renewal for a running attempt, and its stall watchdog. Both are leases and timers:
 * they keep an attempt or end it, and never carry its results. The watchdog reads only
 * heartbeats, which every task sends as it makes progress (`node/heartbeat.ts`, and
 * `beatingYield` for work on this coordinator); no telemetry.
 */
import { attemptKey } from "../../../src/runtime/coordinator/unit-claims.ts";
import { eventLoopYield } from "../node/program.ts";
import { ALARM_MS, errorMessage, type GraphJobContext, jobKey, LEASE_MS, readJobRecord, RENEW_MS } from "./record.ts";

/**
 * When each running attempt of this job last heard from one of its tasks, by `attemptKey`.
 * In memory, as the scan work queues are: an attempt ends if this object restarts.
 */
export type Liveness = Map<string, number>;

/** Beats a working task sends per stall window: a lost or late one must not stall it. */
const BEATS_PER_STALL = 4;

/** The least time between one task's heartbeats, for an attempt that stalls after `stallMs`. */
export function heartbeatMs(stallMs: number): number {
  return Math.floor(stallMs / BEATS_PER_STALL);
}

/** A task of the attempt `key` made progress. An attempt no watchdog holds is ignored. */
export function noteBeat(liveness: Liveness, key: string, now = Date.now()): void {
  if (liveness.has(key)) liveness.set(key, now);
}

/** A yield for task work on this coordinator, each one a beat for its attempt. */
export function beatingYield(liveness: Liveness, jobId: string, attempt: number): () => Promise<void> {
  const key = attemptKey(jobId, attempt);
  return () => {
    noteBeat(liveness, key);
    return eventLoopYield();
  };
}

/** Milliseconds until an attempt last heard from at `lastBeat` stalls; 0 once it has. */
export function untilStall(lastBeat: number, now: number, stallMs: number): number {
  return Math.max(0, lastBeat + stallMs - now);
}

export type Renewal = { stop: () => void; stalled: Promise<string> };

export function startRenewal(ctx: GraphJobContext, jobId: string, attempt: number): Renewal {
  let stopped = false;
  let resolveStall: (reason: string) => void = () => undefined;
  const stalled = new Promise<string>((resolve) => {
    resolveStall = resolve;
  });
  const { stallMs } = ctx.settings;
  const key = attemptKey(jobId, attempt);
  // The attempt's start is its first beat.
  ctx.liveness.set(key, Date.now());
  const watch = (): void => {
    const lastBeat = ctx.liveness.get(key);
    if (stopped || lastBeat === undefined) return;
    const left = untilStall(lastBeat, Date.now(), stallMs);
    if (left > 0) {
      watchdog = setTimeout(watch, left);
      return;
    }
    resolveStall(`stalled: no task progress for ${stallMs}ms`);
  };
  let watchdog = setTimeout(watch, stallMs);
  const timer = setInterval(() => {
    if (stopped) return;
    const renewed = ctx.transaction(async (txn) => {
      if (stopped) return;
      const current = readJobRecord(await txn.get(jobKey(jobId)));
      if (stopped) return;
      if (!current || current.executionAttempt !== attempt) return;
      if (current.state === "completed" || current.state === "failed") return;
      current.leaseUntil = Date.now() + LEASE_MS;
      current.updatedAt = Date.now();
      await txn.put(jobKey(jobId), current);
      if (stopped) return;
      await txn.setAlarm?.(Date.now() + ALARM_MS);
    });
    // A missed renewal is retried on the next tick; the lease outlasts several of them.
    renewed.catch((error: unknown) => {
      console.warn(JSON.stringify({ event: "lease_renewal_failed", jobId, attempt, error: errorMessage(error) }));
    });
  }, RENEW_MS);
  return {
    stalled,
    stop() {
      stopped = true;
      clearInterval(timer);
      clearTimeout(watchdog);
      ctx.liveness.delete(key);
    },
  };
}

export async function recordStall(ctx: GraphJobContext, jobId: string, attempt: number, reason: string): Promise<void> {
  await ctx.transaction(async (txn) => {
    const current = readJobRecord(await txn.get(jobKey(jobId)));
    if (!current || current.executionAttempt !== attempt) return;
    if (current.state === "completed" || current.state === "failed") return;
    if (current.error?.includes("stalled:")) return;
    current.error = reason;
    current.updatedAt = Date.now();
    await txn.put(jobKey(jobId), current);
  });
}
