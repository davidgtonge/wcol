/**
 * A task's heartbeat to its job's coordinator (`WcolCoordinator.heartbeat`), which feeds the
 * attempt's stall watchdog (`coordinator/renewal.ts`). Liveness only: a beat carries no result.
 */
import type { GraphTaskEnv } from "./types.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

type CoordinatorHeartbeat = { heartbeat(params: { jobId: string; attempt: number }): Promise<void> };

/**
 * A heartbeat for one task of `attempt`: call it on every bit of progress. It reaches the
 * coordinator at most once per `everyMs`, and not before `everyMs` has passed: the attempt's
 * start counts as a beat, so a task shorter than `everyMs` sends none.
 */
export function coordinatorHeartbeat(
  env: GraphTaskEnv,
  attempt: { jobId: string; executionAttempt: number },
  everyMs: number,
): () => void {
  const { jobId, executionAttempt } = attempt;
  return throttled(everyMs, async () => {
    const coordinators = env.WCOL_COORDINATOR;
    if (!coordinators) throw new WcolError("bug", "heartbeats need the WCOL_COORDINATOR binding");
    const coordinator = coordinators.get(coordinators.idFromName(jobId)) as unknown as CoordinatorHeartbeat;
    await coordinator.heartbeat({ jobId, attempt: executionAttempt });
  });
}

/** `send`, at most once per `everyMs`, the first time `everyMs` after this is made. */
export function throttled(everyMs: number, send: () => Promise<void>, now: () => number = Date.now): () => void {
  let next = now() + everyMs;
  return () => {
    const at = now();
    if (at < next) return;
    next = at + everyMs;
    // A lost beat can only make the attempt look idle, never finished: the next one covers
    // it, and the watchdog waits several intervals before it stalls the attempt.
    send().catch(() => undefined);
  };
}
