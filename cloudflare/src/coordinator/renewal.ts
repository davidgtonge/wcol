/**
 * Lease renewal for a running attempt, and its stall watchdog. Both are leases and timers:
 * they keep an attempt or end it, and never carry its results. The watchdog reads only
 * heartbeats, which every task sends as it makes progress (`node/heartbeat.ts`, and
 * `beatingYield` for work on this coordinator); no telemetry.
 */
import { attemptKey } from "../../../src/runtime/coordinator/unit-claims.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import { eventLoopYield } from "../node/program.ts";
import { updateAttempt } from "./ledger.ts";
import type { GraphJobContext } from "./context.ts";
import { ALARM_MS, errorMessage, LEASE_MS, RENEW_MS } from "./record.ts";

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

/**
 * A watch over one graph run of an attempt: `stalled` resolves when none of its tasks has
 * beaten for a stall window. A stall is a bug, never retried: an attempt whose infrastructure
 * failed fails that RPC instead of going quiet. Only a running graph's tasks beat, so the
 * attempt's other work (verifying what survived, planning a late read-back, its commit) is
 * not watched: each run starts its own watch, and stops it when it ends.
 */
export type StallWatch = { stalled: Promise<WcolError>; stop: () => void };

export function watchStall(ctx: GraphJobContext, jobId: string, attempt: number): StallWatch {
  let resolveStall: (stall: WcolError) => void = () => undefined;
  const stalled = new Promise<WcolError>((resolve) => {
    resolveStall = resolve;
  });
  const { stallMs } = ctx.settings;
  const key = attemptKey(jobId, attempt);
  // The run's start is its first beat.
  ctx.liveness.set(key, Date.now());
  const watch = (): void => {
    const lastBeat = ctx.liveness.get(key);
    if (lastBeat === undefined) return;
    const left = untilStall(lastBeat, Date.now(), stallMs);
    if (left > 0) {
      watchdog = setTimeout(watch, left);
      return;
    }
    resolveStall(new WcolError("bug", `stalled: no task progress for ${stallMs}ms`));
  };
  let watchdog = setTimeout(watch, stallMs);
  return {
    stalled,
    stop() {
      clearTimeout(watchdog);
      ctx.liveness.delete(key);
    },
  };
}

export type Renewal = { stop: () => void };

/** Keep renewing `attempt`'s lease, and the job's alarm, until stopped. */
export function startRenewal(ctx: GraphJobContext, jobId: string, attempt: number): Renewal {
  let stopped = false;
  const timer = setInterval(() => {
    if (stopped) return;
    const renewed = updateAttempt(ctx, jobId, attempt, async (record, txn) => {
      // Stopped meanwhile: the attempt's failure may have released the lease for recovery.
      if (stopped) return;
      record.leaseUntil = Date.now() + LEASE_MS;
      await txn.setAlarm?.(Date.now() + ALARM_MS);
    });
    // A missed renewal is retried on the next tick; the lease outlasts several of them.
    renewed.catch((error: unknown) => {
      console.warn(JSON.stringify({ event: "lease_renewal_failed", jobId, attempt, error: errorMessage(error) }));
    });
  }, RENEW_MS);
  return {
    stop() {
      stopped = true;
      clearInterval(timer);
    },
  };
}

