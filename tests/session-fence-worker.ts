/**
 * Miniflare Durable Object for session-fence.test.ts.
 * An older cleanup awaits a macrotask, then tries to release an id
 * that a newer execution already replaced.
 */

import { DurableObject } from "cloudflare:workers";
import { claimNode, lastEndOf, releaseNode, type EndReason, type NodeHold } from "../cloudflare/src/node/session.ts";

type FenceEnv = {
  FENCE: {
    idFromName(name: string): unknown;
    get(id: unknown): {
      exercise(): Promise<FenceResult>;
    };
  };
};

type FenceResult = {
  lateReleased: boolean;
  currentId: number | null;
  lastReason: string | null;
};

function macrotask(): Promise<void> {
  const scheduler = (globalThis as { scheduler?: { wait?: (delay: number) => Promise<void> } }).scheduler;
  if (typeof scheduler?.wait === "function") return scheduler.wait(0);
  return new Promise((resolve) => {
    setTimeout(resolve, 0);
  });
}

export class SessionFence extends DurableObject<FenceEnv> {
  async exercise(): Promise<FenceResult> {
    const first = claimNode({ kind: "unclaimed" }, 1, { jobId: "j", executionAttempt: 1 });
    let current: NodeHold = first;
    const oldId = first.execution.id;
    const release = (executionId: number, reason: EndReason): boolean => {
      const { hold, released } = releaseNode(current, executionId, reason);
      current = hold;
      return released !== null;
    };
    const late = (async () => {
      await macrotask();
      return release(oldId, "stream settled");
    })();
    release(oldId, "abortAttempt");
    const second = claimNode(current, 2, { jobId: "j", executionAttempt: 2 });
    current = second;
    const lateReleased = await late;
    return {
      lateReleased,
      currentId: current === second ? second.execution.id : null,
      lastReason: lastEndOf(current)?.reason ?? null,
    };
  }
}

export default {
  async fetch(_request: Request, env: FenceEnv): Promise<Response> {
    const stub = env.FENCE.get(env.FENCE.idFromName("fence"));
    return Response.json(await stub.exercise());
  },
};
