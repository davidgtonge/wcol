/**
 * A K-means job's resident session on a node: the graph one load leaves in its Wasm, which the
 * session keeps and the job's rounds then ask in turn. The node (`node.ts`) decides when a session may be
 * used and when it ends; this file is what is done with one.
 */

import { WcolError } from "../../../src/runtime/error-class.ts";
import { RESIDENT_COMMAND, type ResidentGraph, type ResidentMemoryStats } from "../../../src/runtime/host/resident-graph.ts";
import { runResidentTaskOnNode } from "./run.ts";
import type {
  GraphTaskEnv,
  ResidentKMeansLoadParams,
  ResidentKMeansNormalizeParams,
  ResidentKMeansReleaseParams,
  ResidentKMeansRoundParams,
  RunResidentTaskOnNodeOptions,
} from "./types.ts";

const RESIDENT_SESSION_TTL_MS = 10 * 60 * 1000;

type ResidentMemorySample = ResidentMemoryStats & { wallMs: number };

async function measureResident(graph: ResidentGraph, started: number): Promise<ResidentMemorySample> {
  const memory = await graph.memory();
  return { ...memory, wallMs: performance.now() - started };
}

export type ResidentKMeansSession = {
  jobId: string;
  attempt: number;
  sessionId: string;
  graph: ResidentGraph;
  taskId: number;
  memory: {
    load: ResidentMemorySample;
    normalization?: ResidentMemorySample;
    rounds?: ResidentMemorySample & { count: number };
  };
  nextIteration: number;
  expiresAt: number;
};

/** Whether `session` is `params`'s attempt of its job. */
export function residentOfAttempt(session: ResidentKMeansSession, params: { jobId: string; executionAttempt: number }): boolean {
  return session.jobId === params.jobId && session.attempt === params.executionAttempt;
}

/** Whether `session` is the one `params` names. */
export function isResidentSession(session: ResidentKMeansSession | null, params: ResidentKMeansReleaseParams): session is ResidentKMeansSession {
  return session !== null && residentOfAttempt(session, params) && session.sessionId === params.sessionId;
}

/** The session `params` names, which must be the node's and still in its time. */
export function requireResidentSession(session: ResidentKMeansSession | null, params: ResidentKMeansReleaseParams): ResidentKMeansSession {
  if (!isResidentSession(session, params)) throw new WcolError("retryable", "resident K-means session is missing or fenced");
  if (Date.now() >= session.expiresAt) throw new WcolError("retryable", "resident K-means session expired");
  return session;
}

/** Run the load task and keep its graph as a session. */
export async function loadResidentSession(
  options: Omit<RunResidentTaskOnNodeOptions, "params"> & { params: ResidentKMeansLoadParams },
): Promise<ResidentKMeansSession> {
  const { params } = options;
  const started = performance.now();
  const graph = await runResidentTaskOnNode(options);
  let load: ResidentMemorySample;
  try {
    load = await measureResident(graph, started);
  } catch (error) {
    await graph.release();
    throw error;
  }
  return {
    jobId: params.jobId,
    attempt: params.executionAttempt,
    sessionId: params.sessionId,
    graph,
    taskId: params.taskId,
    memory: { load },
    nextIteration: params.startIteration,
    expiresAt: Date.now() + RESIDENT_SESSION_TTL_MS,
  };
}

export async function normalizeResident(session: ResidentKMeansSession, params: ResidentKMeansNormalizeParams): Promise<void> {
  const started = performance.now();
  await session.graph.request(RESIDENT_COMMAND.normalize, params.normalization);
  session.memory.normalization = await measureResident(session.graph, started);
  session.expiresAt = Date.now() + RESIDENT_SESSION_TTL_MS;
}

/** One round: the session's partial for `params.globalState`. */
export async function runResidentRound(session: ResidentKMeansSession, params: ResidentKMeansRoundParams): Promise<Uint8Array> {
  if (params.iteration !== session.nextIteration) throw new WcolError("retryable", "resident K-means iteration is stale or out of order");
  const started = performance.now();
  const partial = await session.graph.request(RESIDENT_COMMAND.round, params.globalState);
  const memory = await measureResident(session.graph, started);
  session.memory.rounds = {
    ...memory,
    wallMs: (session.memory.rounds?.wallMs ?? 0) + memory.wallMs,
    count: (session.memory.rounds?.count ?? 0) + 1,
  };
  session.nextIteration += 1;
  session.expiresAt = Date.now() + RESIDENT_SESSION_TTL_MS;
  return partial;
}

/** Release the session's graph and report the memory it took. A failed report is logged. */
export async function endResidentSession(session: ResidentKMeansSession, output: GraphTaskEnv["OUTPUT"]): Promise<void> {
  await session.graph.release();
  await output
    ?.put(`_jobs/${session.jobId}/a${session.attempt}/t${session.taskId}-resident-memory.json`, JSON.stringify(session.memory))
    .catch((error: unknown) => {
      console.warn(JSON.stringify({ event: "resident_memory_report_failed", error: String(error) }));
    });
}
