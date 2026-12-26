/**
 * The graph runner: every graph the planner makes for a query job, through one narrow adapter
 * per host (`GraphRemote`). Scans (tasks without inputs) run in a window and open their own
 * edges; the tasks they feed (reducers, range workers, a gather's root) are prepared to take
 * those edges; a join's tasks open edges of their own, to a second tier of such tasks; and a
 * finalizer fed by those tasks takes their output streams through the runner.
 * What each task runs and where its output goes is the plan's; where a task runs and how an
 * edge moves its bytes is the adapter's.
 */

import { COORDINATOR_SLOT, type ExecutionEdge, type TaskKind } from "../execution-graph.ts";
import type { ExportObject } from "../host/hive-upload-sink.ts";
import type { GraphPlan } from "./job-replay.ts";
import { finalizerInputBudget, finalizerInputGuard } from "./task-errors.ts";
import { classOf, isSecondary, messageOf, present, WcolError } from "../error-class.ts";
import { createStageTimeline, type StageTimeline } from "./stage-timeline.ts";
import { createLimiter } from "../concurrency.ts";

/**
 * A job's opening and fan-in limits when nothing sets them (`WCOL_DISPATCH_CONCURRENCY`,
 * `WCOL_MAX_ACTIVE_INGRESS`, `WCOL_MAX_ACTIVE_SCANS` on Cloudflare).
 */
export const DEFAULT_LIMITS = { openingConcurrency: 6, maxActiveIngress: 8, maxActiveScans: 16 } as const;
/** How long an abort may take before the job reports its failure anyway. */
const ABORT_BOUND_MS = 5_000;

/** Whether `message` is the platform's of an overloaded Durable Object: it says so in text alone. */
export function saysOverloaded(message: string): boolean {
  return message.includes("Durable Object is overloaded");
}

/** Whether `message` is the platform's of a stream over RPC whose sender went away: it says so in text alone. */
function saysDisconnected(message: string): boolean {
  return message.includes("disconnected prematurely");
}

/**
 * The failure that caused the others: one WCOL classed as not retryable (a stall among them),
 * or an overload, before any other, and last what the abort does afterwards: a failure WCOL
 * marked secondary, or a stream the platform cut. Only the platform's own messages are matched
 * as text: they carry nothing else.
 */
export function preferHashFailure(current: unknown, next: unknown): unknown {
  if (!current) return next;
  const rank = (error: unknown) => {
    const message = messageOf(error);
    if (classOf(error) !== "retryable" || saysOverloaded(message)) return 0;
    return isSecondary(error) || saysDisconnected(message) ? 2 : 1;
  };
  return rank(next) < rank(current) ? next : current;
}

/** Wait for `work` to settle, at most `ms`; never rejects. A stuck isolate must not hold the job. */
function settleWithin(work: Promise<unknown>, ms: number): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    void work.then(
      () => undefined,
      () => undefined,
    ).finally(() => {
      clearTimeout(timer);
      resolve();
    });
  });
}

export type RunnableTask = {
  taskId: number;
  slot: number;
  kind: TaskKind;
  program: Uint8Array;
};

/** One of a task's edges: its output port `partition` (0 for a whole stream) into `taskId` on `slot`. */
export type EdgeDestination = { partition: number; slot: number; taskId: number };

/** An object of a job's output, as the job records it. */
export type ObjectPart = ExportObject & { parts: number; taskId?: number };

/** What a task whose output leaves the graph wrote: bytes this host holds, or objects it uploaded. */
export type SinkOutput = { kind: "bytes"; bytes: Uint8Array } | { kind: "objects"; objects: ExportObject[] };

/** Where a scan's output goes: along its edges, which the scan's host opens, or into its sink. */
export type ScanOutput = { kind: "edges"; destinations: readonly EdgeDestination[] } | { kind: "sink" };

export type ScanResult =
  /** `sentBytes`: what the scan sent along all its edges. */
  | { kind: "edges"; openedPartitions: number[]; sentBytes: number; invokedSlots: number[] }
  | { kind: "sink"; output: SinkOutput; invokedSlots: number[] };

/**
 * Where a prepared task's output goes: to the finalizer, as a stream the runner attaches; along
 * its edges, which its host opens, into input `input` of each task they reach; into its sink; or
 * through the shard export the plan puts after it on its slot, into that export's
 * sink (task `taskId`).
 */
export type TaskOutput =
  | { kind: "stream"; attach(body: ReadableStream<Uint8Array>): void }
  | { kind: "edges"; input: number; destinations: readonly EdgeDestination[] }
  | { kind: "sink" }
  | { kind: "export"; taskId: number; program: Uint8Array };

/** A task that takes edges. Input `i` is its `i`th producer's: a scan, or a task the scans feed. */
export type PreparedTask = {
  accept(input: number, stream: ReadableStream<Uint8Array>): Promise<void>;
  /** Input `input` carries nothing. */
  completeInput(input: number): Promise<void>;
  /** No more inputs come. Resolves once the output is settled: with what a sink wrote, else null. */
  seal(): Promise<SinkOutput | null>;
  /** Stop the task. Resolves with the failure it had first, if its output cannot carry one. */
  abort(error: unknown): Promise<unknown>;
  /**
   * The task's failure, also before it is sealed: a task nothing waits on yet (a finalizer, a
   * sink) must still fail the attempt. Null once it has ended without one, and at once for a
   * task whose failures reach the runner another way. It must settle: what waits on it holds
   * the attempt, and with it the attempt's Wasm memory.
   */
  failure: Promise<{ error: unknown } | null>;
  invokedSlots: number[];
};

/** Bounds tasks being opened. A scan opens inside it and runs outside it. */
type OpenLimit = <T>(open: () => Promise<T>) => Promise<T>;

/** Where a host runs a graph's tasks: one adapter, whatever the graph's shape. */
export type GraphRemote = {
  /** Make `task` ready to take `inputs` edges, its output going to `output`. */
  prepareTask: (task: RunnableTask, inputs: number, output: TaskOutput) => Promise<PreparedTask>;
  /**
   * Run a task without inputs to its end. Its opening goes through `open`, which bounds how
   * many open at once; `maxActiveScans` bounds how many run.
   */
  runScan: (task: RunnableTask, scanIndex: number, output: ScanOutput, open: OpenLimit) => Promise<ScanResult>;
  /** Best-effort. The caller bounds the wait; a stuck isolate must not hold the job. */
  abortTask?: (task: RunnableTask, error: unknown) => Promise<void>;
};

/**
 * One adapter from two: `here` runs the tasks the plan puts on the coordinator's own slot,
 * `nodes` every other. No host carries an edge from one side's task to the other's, and
 * the plans have none.
 */
export function bySlot(here: GraphRemote, nodes: GraphRemote): GraphRemote {
  const side = (task: { slot: number }) => (task.slot === COORDINATOR_SLOT ? here : nodes);
  const oneSide = (task: RunnableTask, output: ScanOutput | TaskOutput): void => {
    if (output.kind === "edges" && output.destinations.some((destination) => side(destination) !== side(task))) {
      throw new WcolError("bug", `task ${task.taskId} on slot ${task.slot} sends to another host's task`);
    }
  };
  return {
    prepareTask: async (task, inputs, output) => {
      oneSide(task, output);
      return side(task).prepareTask(task, inputs, output);
    },
    runScan: async (task, scanIndex, output, open) => {
      oneSide(task, output);
      return side(task).runScan(task, scanIndex, output, open);
    },
    abortTask: async (task, error) => {
      await side(task).abortTask?.(task, error);
    },
  };
}

export type GraphTiming = {
  reducerOpenMs: number;
  scanPhaseMs: number;
  peakSimultaneousScans: number;
  openedEdges: number;
  finalizerMs: number;
  /** Bytes the task that answers took before it answered (`finalizerInputBytes`). */
  finalizerInputBytes: number;
};

export type GraphResult = {
  /** What each task whose output leaves the graph wrote, in task order. */
  sinks: { taskId: number; output: SinkOutput }[];
  invokedSlots: number[];
  timing: GraphTiming;
};

export type GraphRunOptions = {
  plan: GraphPlan;
  remote: GraphRemote;
  /** Tasks being opened at once. */
  openingConcurrency?: number;
  /** Scan start window: a scan starts only within this many of the oldest unfinished one. */
  maxActiveIngress?: number;
  /** Scans running at once. */
  maxActiveScans?: number;
  /**
   * Bytes the task that answers may take before it answers: the finalizer from the tasks
   * streaming into it, or a gather's root from its scans. `finalizerInputBudget` of its inputs
   * unless set.
   */
  finalizerInputBytes?: number;
  /** Resolves when the attempt has had no task progress. Independent of the scan promises. */
  stalled?: Promise<WcolError>;
  /** Told of a stall before the attempt aborts with it. */
  onStall?: (stall: WcolError) => Promise<void>;
  /** Stops the job: it aborts the attempt and rejects with the signal's reason. */
  signal?: AbortSignal;
  /** Stage spans for this attempt; the caller persists them. */
  timeline?: StageTimeline;
};

type Scan = { task: RunnableTask; output: ScanOutput };
/** A task fed by `inputs` producers; `port` is its input on the finalizer when it streams there. */
type Consumer = {
  task: RunnableTask;
  inputs: number;
  output:
    | { kind: "finalizer"; port: number }
    | { kind: "edges"; input: number; destinations: readonly EdgeDestination[] }
    | { kind: "sink" } | { kind: "export"; taskId: number; program: Uint8Array };
};
/** `tiers`: the tasks every scan feeds, then those that every one of them feeds, if any do. */
type GraphShape = { scans: Scan[]; tiers: Consumer[][]; finalizer: { task: RunnableTask; inputs: number } | null };

/**
 * The graph as the runner drives it, read once from the plan. Pure. Scans are the tasks
 * without inputs, in task order. A consumer takes one edge from every task of the tier before
 * it, the scans or, for the partitions a join's tasks send, those; input `i` from its `i`th
 * task. A task fed whole streams by the last tier is a shard export on its producer's slot, run
 * there as that producer's output, or the one finalizer, taking each producer's stream on the
 * port of its edge. Any other shape is refused: no host here runs it.
 */
export function graphShape(plan: GraphPlan): GraphShape {
  const byId = new Map(plan.tasks.map((task) => [task.id, task]));
  const runnable = (id: number): RunnableTask => {
    const task = byId.get(id);
    if (!task) throw new WcolError("bug", `graph missing task ${id}`);
    return { taskId: id, slot: task.slot, kind: task.kind, program: task.program };
  };
  /** The plan's edges by the task at one end, indexed once: every task asks, several times. */
  const edgesBy = (end: "from" | "to") => {
    const byTask = new Map<number, ExecutionEdge[]>();
    for (const edge of plan.edges) {
      const edges = byTask.get(edge[end]);
      if (edges) edges.push(edge);
      else byTask.set(edge[end], [edge]);
    }
    return (id: number): readonly ExecutionEdge[] => byTask.get(id) ?? [];
  };
  const into = edgesBy("to");
  const outOf = edgesBy("from");
  const ids = plan.tasks.map((task) => task.id).sort((left, right) => left - right);
  const scanIds = ids.filter((id) => into(id).length === 0);
  /** The tasks that take one edge from each of `producers`, and none from another. */
  const fedBy = (producers: readonly number[], fed: (id: number) => boolean): number[] => {
    const from = new Set(producers);
    const tier = ids.filter((id) => into(id).length > 0 && into(id).every((edge) => from.has(edge.from)) && fed(id));
    for (const id of tier) {
      const edges = into(id);
      if (edges.length !== producers.length || new Set(edges.map((edge) => edge.from)).size !== producers.length) {
        throw new WcolError("bug", `task ${id} takes ${edges.length} edges from ${producers.length} tasks; a consumer takes one from each`);
      }
    }
    return tier;
  };
  const first = fedBy(scanIds, () => true);
  const second = fedBy(first, (id) => into(id).every((edge) => edge.partition !== undefined));
  const tierIds = second.length > 0 ? [first, second] : [first];
  const last = new Set(tierIds.at(-1));
  const placed = new Set([...scanIds, ...tierIds.flat()]);
  const exports = new Map<number, { taskId: number; program: Uint8Array }>();
  let finalizer: GraphShape["finalizer"] = null;
  for (const id of ids.filter((item) => !placed.has(item))) {
    const edges = into(id);
    if (outOf(id).length > 0 || edges.some((edge) => !last.has(edge.from))) {
      throw new WcolError("bug", `task ${id} is deeper than scans, the tasks they feed and one finalizer`);
    }
    const task = runnable(id);
    if (task.kind === "shard_export") {
      const [only, ...others] = edges;
      const producer = only && others.length === 0 ? byId.get(only.from) : undefined;
      if (!producer || producer.slot !== task.slot) {
        throw new WcolError("bug", `shard export ${id} takes ${edges.length} producers; it must take one, on its own slot`);
      }
      exports.set(producer.id, { taskId: id, program: task.program });
      continue;
    }
    if (finalizer) throw new WcolError("bug", `graph has two finalizers: tasks ${finalizer.task.taskId} and ${id}`);
    finalizer = { task, inputs: edges.length };
  }
  const finalizerEdges = finalizer ? into(finalizer.task.taskId) : [];
  const destinationsOf = (id: number): EdgeDestination[] => {
    const edges = outOf(id);
    if (edges.length > 1 && edges.some((edge) => edge.partition === undefined)) {
      throw new WcolError("bug", `task ${id} streams to ${edges.length} tasks; a whole stream has one consumer`);
    }
    return edges.map((edge) => ({ partition: edge.partition ?? 0, slot: runnable(edge.to).slot, taskId: edge.to }));
  };
  const scans = scanIds.map((id): Scan => {
    const destinations = destinationsOf(id);
    return { task: runnable(id), output: destinations.length === 0 ? { kind: "sink" } : { kind: "edges", destinations } };
  });
  const outputOf = (id: number, input: number): Consumer["output"] => {
    const shard = exports.get(id);
    if (shard) return { kind: "export", ...shard };
    const port = finalizerEdges.findIndex((edge) => edge.from === id);
    if (port >= 0) return { kind: "finalizer", port };
    const destinations = destinationsOf(id);
    return destinations.length === 0 ? { kind: "sink" } : { kind: "edges", input, destinations };
  };
  const tiers = tierIds.map((tier) =>
    tier.map((id, input): Consumer => ({ task: runnable(id), inputs: into(id).length, output: outputOf(id, input) })),
  );
  return { scans, tiers, finalizer };
}

type FailureLatch = {
  note(error: unknown): void;
  current(): unknown;
  /** `work`, unless the attempt fails (or stalls) first: then the attempt's failure. */
  gate<T>(work: Promise<T>): Promise<T>;
};

/** The best failure seen so far (see `preferHashFailure`), the first of which ends every `gate`. */
function failureLatch(): FailureLatch {
  let failure: unknown = null;
  let wake!: () => void;
  const failed = new Promise<void>((resolve) => {
    wake = resolve;
  });
  return {
    note(error) {
      failure = preferHashFailure(failure, error ?? new WcolError("retryable", "graph job failed"));
      wake();
    },
    current: () => failure,
    async gate(work) {
      const winner = await Promise.race([
        work.then(
          (value) => ({ kind: "value" as const, value }),
          (error: unknown) => ({ kind: "error" as const, error }),
        ),
        failed.then(() => ({ kind: "failed" as const })),
      ]);
      switch (winner.kind) {
        case "value":
          return winner.value;
        case "error":
          throw winner.error;
        case "failed":
          throw failure;
      }
    },
  };
}

/** A sink's output, or an error naming the task: a sink must say what it wrote. */
function sinkOf(taskId: number, output: SinkOutput | null): { taskId: number; output: SinkOutput } {
  if (!output) throw new WcolError("bug", `task ${taskId} wrote nothing out of the graph`);
  return { taskId, output };
}

/** What the consumers that write out of the graph wrote, each beside what its seal resolved with. Pure. */
function consumerSinks(consumers: readonly Consumer[], sealed: readonly (SinkOutput | null)[]): { taskId: number; output: SinkOutput }[] {
  return consumers.flatMap((consumer, index) => {
    if (consumer.output.kind === "sink") return [sinkOf(consumer.task.taskId, sealed[index] ?? null)];
    if (consumer.output.kind === "export") return [sinkOf(consumer.output.taskId, sealed[index] ?? null)];
    return [];
  });
}

/**
 * How many scans may be started past the oldest unfinished one, and how many may run. Pure.
 * The window bounds the inputs a consumer has open at once; scans that send nothing on have none.
 */
function scanLimits(options: GraphRunOptions, shape: GraphShape): { scanWindow: number; maxActiveScans: number } {
  const sendOn = shape.tiers.some((tier) => tier.length > 0) || shape.finalizer !== null;
  return {
    scanWindow: sendOn ? Math.max(1, options.maxActiveIngress ?? DEFAULT_LIMITS.maxActiveIngress) : shape.scans.length,
    maxActiveScans: Math.max(1, options.maxActiveScans ?? DEFAULT_LIMITS.maxActiveScans),
  };
}

/**
 * Whose bytes the answering task's budget counts. Pure. The inputs of the task that answers a
 * JSON query, before it answers, share one budget, a share for each: the finalizer's streams,
 * which pass through the runner, or a gather root's scans, which send to it directly and are
 * counted as each reports what it sent. Past the budget the attempt fails fatally (another
 * attempt sends the same), before the root's answer is taken.
 */
function answerInputs(plan: GraphPlan, shape: GraphShape): { rootTakesScans: boolean; count: number } {
  const rootIsConsumer = shape.tiers.some((tier) => tier.some((consumer) => consumer.task.taskId === plan.rootTaskId));
  const rootTakesScans = !shape.finalizer && plan.rootOutput !== "parquet" && rootIsConsumer;
  return { rootTakesScans, count: shape.finalizer ? shape.finalizer.inputs : rootTakesScans ? shape.scans.length : 0 };
}

/**
 * One attempt at a graph: what `runGraph` settles before any task starts, and below that all
 * that changes while the attempt runs. Only this file's functions see it.
 */
type Attempt = {
  readonly remote: GraphRemote;
  readonly timeline: StageTimeline;
  readonly shape: GraphShape;
  /** Every tier's tasks, in the order `prepareConsumers` resolves their handles. */
  readonly consumers: readonly Consumer[];
  readonly openLimit: OpenLimit;
  readonly scanWindow: number;
  readonly maxActiveScans: number;
  /** A gather's root takes its scans' bytes directly: the runner counts what each scan sent. */
  readonly rootTakesScans: boolean;
  readonly answerInput: ReturnType<typeof finalizerInputGuard>;

  readonly failures: FailureLatch;
  /** The slots tasks ran on. */
  readonly invokedSlots: Set<number>;
  /** Tasks prepared so far, by task id: the ones an abort reaches through their handle. */
  readonly handles: Map<number, PreparedTask>;
  readonly activeScans: Set<Promise<void>>;
  readonly sinks: { taskId: number; output: SinkOutput }[];
  /** Producer streams being handed to the finalizer; all are in before it is sealed. */
  readonly attaching: Promise<void>[];
  /** The finalizer's handle, if the graph has one: set once, before any other task starts. */
  finalizerHandle?: Promise<PreparedTask>;
  /** Every consumer's handle, in `consumers`' order: set by the first `prepareConsumers`. */
  preparing?: Promise<PreparedTask[]>;
  reducerOpenMs: number;
};

function openAttempt(options: GraphRunOptions): Attempt {
  const shape = graphShape(options.plan);
  const answer = answerInputs(options.plan, shape);
  return {
    remote: options.remote,
    timeline: options.timeline ?? createStageTimeline(),
    shape,
    consumers: shape.tiers.flat(),
    openLimit: createLimiter(options.openingConcurrency ?? DEFAULT_LIMITS.openingConcurrency),
    ...scanLimits(options, shape),
    rootTakesScans: answer.rootTakesScans,
    answerInput: finalizerInputGuard(options.finalizerInputBytes ?? finalizerInputBudget(answer.count)),
    failures: failureLatch(),
    invokedSlots: new Set(),
    handles: new Map(),
    activeScans: new Set(),
    sinks: [],
    attaching: [],
    reducerOpenMs: 0,
  };
}

/**
 * Fail the attempt when `signal` aborts or the attempt stalls. Returns what ends the watch: a
 * stall fails the attempt only while its graph runs, as the commit after it beats no task.
 */
function watchAttempt(failures: FailureLatch, options: GraphRunOptions): () => void {
  const onAbort = () => failures.note(options.signal?.reason ?? new WcolError("retryable", "graph job aborted"));
  if (options.signal?.aborted) onAbort();
  options.signal?.addEventListener("abort", onAbort, { once: true });
  let running = true;
  void options.stalled?.then(async (stall) => {
    if (!running) return;
    await options.onStall?.(stall).catch(() => undefined);
    failures.note(stall);
  });
  return () => {
    running = false;
    options.signal?.removeEventListener("abort", onAbort);
  };
}

/** Abort a prepared task, bounded, and note the failure it had before this one reached it. */
function abortPrepared(failures: FailureLatch, handle: PreparedTask, error: unknown): Promise<void> {
  return settleWithin(
    handle.abort(error).then((own) => {
      if (own) failures.note(own);
    }),
    ABORT_BOUND_MS,
  );
}

/** Prepare `task`; once it is up an abort reaches it, also one that came while it opened. */
async function prepare(attempt: Attempt, task: RunnableTask, inputs: number, output: TaskOutput): Promise<PreparedTask> {
  const { failures } = attempt;
  const handle = await attempt.timeline.span("prepareReducer", { taskId: task.taskId }, () => attempt.remote.prepareTask(task, inputs, output));
  for (const slot of handle.invokedSlots) attempt.invokedSlots.add(slot);
  attempt.handles.set(task.taskId, handle);
  void handle.failure.then((failed) => {
    if (failed) failures.note(failed.error);
  });
  const failure = failures.current();
  if (failure) await abortPrepared(failures, handle, failure);
  return handle;
}

/** A consumer's output stream, guarded, into the finalizer's port `port`. */
function attachToFinalizer(attempt: Attempt, task: RunnableTask, port: number): (body: ReadableStream<Uint8Array>) => void {
  return (body) => {
    const guarded = attempt.answerInput.wrap(body, `task ${task.taskId}`);
    const attached = (async () => {
      if (!attempt.finalizerHandle) throw new WcolError("bug", `task ${task.taskId} streams to a finalizer the graph does not have`);
      await (await attempt.finalizerHandle).accept(port, guarded);
    })().catch((error: unknown) => {
      void guarded.cancel(error).catch(() => undefined);
      attempt.failures.note(error);
    });
    attempt.attaching.push(attached);
  };
}

function outputOf(attempt: Attempt, consumer: Consumer): TaskOutput {
  switch (consumer.output.kind) {
    case "finalizer":
      return { kind: "stream", attach: attachToFinalizer(attempt, consumer.task, consumer.output.port) };
    case "edges":
      return consumer.output;
    case "sink":
      return { kind: "sink" };
    case "export":
      return { kind: "export", taskId: consumer.output.taskId, program: consumer.output.program };
  }
}

/**
 * Every consumer at once (the plan bounds the count, at most 64), right after the first
 * wave of scans is sent: scans are the critical path, and a consumer holds an early edge
 * until its session is ready. Sent first, 64 prepares delayed the scans' arrival.
 */
function prepareConsumers(attempt: Attempt): Promise<PreparedTask[]> {
  if (attempt.preparing) return attempt.preparing;
  const openStarted = performance.now();
  const preparing = Promise.all(
    attempt.consumers.map((consumer) => prepare(attempt, consumer.task, consumer.inputs, outputOf(attempt, consumer))),
  );
  attempt.preparing = preparing;
  preparing.then(
    () => {
      attempt.reducerOpenMs = performance.now() - openStarted;
    },
    (error: unknown) => attempt.failures.note(error),
  );
  return preparing;
}

/** Prepared tasks through their handles; scans, and tasks with no handle yet, through `abortTask`. */
async function abortAttempt(attempt: Attempt, error: unknown): Promise<void> {
  const { shape, handles } = attempt;
  const abortTask = attempt.remote.abortTask;
  const others = [
    ...shape.scans.map((scan) => scan.task),
    ...attempt.consumers.map((consumer) => consumer.task),
    ...(shape.finalizer ? [shape.finalizer.task] : []),
  ].filter((task) => !handles.has(task.taskId));
  await Promise.all([
    ...[...handles.values()].map((handle) => abortPrepared(attempt.failures, handle, error)),
    ...(abortTask ? others.map((task) => settleWithin(abortTask(task, error), ABORT_BOUND_MS)) : []),
  ]);
  // Tasks still preparing abort themselves as they come up; scans on a stuck isolate may
  // never settle. Wait for both, bounded, so the original failure still surfaces.
  if (attempt.preparing) await settleWithin(attempt.preparing, ABORT_BOUND_MS);
  if (attempt.finalizerHandle) await settleWithin(attempt.finalizerHandle, ABORT_BOUND_MS);
  await settleWithin(Promise.allSettled(attempt.activeScans), ABORT_BOUND_MS);
}

/** One scan: run it, then complete the consumers it sent nothing to. Failures are noted, not thrown. */
async function runScan(attempt: Attempt, scanIndex: number): Promise<{ openedEdges: number }> {
  const { timeline } = attempt;
  const scan = present(attempt.shape.scans[scanIndex], `scan ${scanIndex}`);
  const ids = { taskId: scan.task.taskId, scanIndex };
  const queuedAt = timeline.now();
  // Time between entering the scan window and getting an opening permit.
  const open: OpenLimit = (work) => attempt.openLimit(() => {
    timeline.record({ stage: "scanWait", ...ids, startMs: queuedAt, endMs: timeline.now(), outcome: "ok" });
    return work();
  });
  try {
    const ran = await timeline.span("scan", ids, () => attempt.remote.runScan(scan.task, scanIndex, scan.output, open));
    for (const slot of ran.invokedSlots) attempt.invokedSlots.add(slot);
    if (ran.kind === "sink") {
      attempt.sinks.push({ taskId: scan.task.taskId, output: ran.output });
      return { openedEdges: 0 };
    }
    if (scan.output.kind !== "edges") throw new WcolError("bug", `scan ${scan.task.taskId} reported edges it does not have`);
    if (attempt.rootTakesScans) attempt.answerInput.count(ran.sentBytes);
    const opened = new Set(ran.openedPartitions);
    const empty = scan.output.destinations.filter((destination) => !opened.has(destination.partition));
    if (empty.length > 0) {
      await prepareConsumers(attempt);
      await timeline.span("completeScan", ids, () =>
        Promise.all(
          empty.map((destination) =>
            present(attempt.handles.get(destination.taskId), `the consumer task ${destination.taskId}`).completeInput(scanIndex),
          ),
        ),
      );
    }
    return { openedEdges: ran.openedPartitions.length };
  } catch (error) {
    attempt.failures.note(error);
    return { openedEdges: 0 };
  }
}

/**
 * Scans in order: each starts within `scanWindow` of the oldest unfinished one, at most
 * `maxActiveScans` at once. Returns when all finished; a failure throws through `failures.gate`.
 */
async function scheduleScans(attempt: Attempt): Promise<{ peakSimultaneous: number; openedEdges: number }> {
  const { failures, activeScans } = attempt;
  const scans = attempt.shape.scans.length;
  const closed = new Array<boolean>(scans).fill(false);
  let oldest = 0;
  let next = 0;
  let peakSimultaneous = 0;
  let openedEdges = 0;
  while (oldest < scans && !failures.current()) {
    while (next < scans && next < oldest + attempt.scanWindow && activeScans.size < attempt.maxActiveScans) {
      const scanIndex = next;
      next += 1;
      const task = runScan(attempt, scanIndex).then((result) => {
        openedEdges += result.openedEdges;
        closed[scanIndex] = true;
        while (oldest < scans && closed[oldest]) oldest += 1;
        activeScans.delete(task);
      });
      activeScans.add(task);
      peakSimultaneous = Math.max(peakSimultaneous, activeScans.size);
    }
    void prepareConsumers(attempt);
    if (activeScans.size === 0) break;
    await failures.gate(Promise.race(activeScans));
  }
  const failure = failures.current();
  if (failure) throw failure;
  return { peakSimultaneous, openedEdges };
}

/** Seal `prepared`, the consumers' handles, a tier at a time: once one has ended, no more edges reach the next. */
async function sealTiers(tiers: readonly (readonly Consumer[])[], prepared: readonly PreparedTask[]): Promise<(SinkOutput | null)[]> {
  const sealed: (SinkOutput | null)[] = [];
  for (const tier of tiers) {
    const handles = prepared.slice(sealed.length, sealed.length + tier.length);
    sealed.push(...(await Promise.all(handles.map((handle) => handle.seal()))));
  }
  return sealed;
}

/**
 * Run `plan` on `remote`. Any failure (a scan, a prepared task, the finalizer, a stall or
 * `signal`) aborts the whole attempt, bounded, before the best failure is thrown.
 */
export async function runGraph(options: GraphRunOptions): Promise<GraphResult> {
  const attempt = openAttempt(options);
  const { failures, timeline, sinks } = attempt;
  const { finalizer, tiers } = attempt.shape;
  const endWatch = watchAttempt(failures, options);

  // The finalizer first: the tasks streaming into it attach as they come up.
  const finalizerStartedAt = performance.now();
  if (finalizer) {
    attempt.finalizerHandle = prepare(attempt, finalizer.task, finalizer.inputs, { kind: "sink" });
    void attempt.finalizerHandle.catch((error: unknown) => failures.note(error));
  }

  try {
    const scanStartedAt = performance.now();
    const scheduled = await scheduleScans(attempt);
    const prepared = await failures.gate(prepareConsumers(attempt));
    const sealed = await failures.gate(timeline.span("seal", {}, () => sealTiers(tiers, prepared)));
    sinks.push(...consumerSinks(attempt.consumers, sealed));
    if (finalizer && attempt.finalizerHandle) {
      // The finalizer ran alongside the scans; this is the drain after the last seal.
      const handle = await failures.gate(attempt.finalizerHandle);
      await failures.gate(Promise.all(attempt.attaching));
      const output = await failures.gate(timeline.span("finalize", { taskId: finalizer.task.taskId }, () => handle.seal()));
      sinks.push(sinkOf(finalizer.task.taskId, output));
    }
    const timing: GraphTiming = {
      reducerOpenMs: attempt.reducerOpenMs,
      scanPhaseMs: performance.now() - scanStartedAt,
      peakSimultaneousScans: scheduled.peakSimultaneous,
      openedEdges: scheduled.openedEdges,
      finalizerMs: finalizer ? performance.now() - finalizerStartedAt : 0,
      finalizerInputBytes: attempt.answerInput.bytes(),
    };
    sinks.sort((left, right) => left.taskId - right.taskId);
    return { sinks, invokedSlots: [...attempt.invokedSlots], timing };
  } catch (error) {
    failures.note(error);
    await abortAttempt(attempt, failures.current());
    // A cause can arrive while the attempt aborts: a task's own failure, or a stall a lost
    // read was waiting on.
    throw failures.current();
  } finally {
    endWatch();
  }
}

/** The bytes the plan's root wrote: a query's rows, or a late job's picked rows. */
export function rootBytes(plan: GraphPlan, result: GraphResult): Uint8Array {
  const root = result.sinks.find((sink) => sink.taskId === plan.rootTaskId);
  if (!root) throw new WcolError("bug", `graph root ${plan.rootTaskId} wrote nothing`);
  if (root.output.kind !== "bytes") throw new WcolError("bug", `graph root ${plan.rootTaskId} wrote objects, not bytes`);
  return root.output.bytes;
}

/** Every object the graph's sinks uploaded, each tagged with the task that wrote it. */
export function sinkObjects(result: GraphResult): ObjectPart[] {
  return result.sinks.flatMap((sink) => {
    if (sink.output.kind !== "objects") throw new WcolError("bug", `task ${sink.taskId} kept its output in memory; an export uploads it`);
    return sink.output.objects.map((object) => ({ ...object, parts: 1, taskId: sink.taskId }));
  });
}
