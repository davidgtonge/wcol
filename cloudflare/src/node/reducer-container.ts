/**
 * A hash reducer in a Cloudflare Container: the native reducer (`rust/wcol-reducer-server`) with
 * dedicated memory and local-disk spill, behind the same RPC methods a node reducer answers.
 *
 * The container app uses the `durable_object` scheduling policy, so nothing is provisioned
 * until this object starts its container. It starts on `prepareTask`; once its output has been
 * read, or the attempt aborts, it is kept for the next reducer, for a time (`kept-container.ts`).
 * The inactivity timeout is a backstop for a coordinator that disappears mid-job, and the
 * deadline alarm one for a container kept busy (and billed) by an attempt nobody ends.
 *
 * The object is one attempt's slot (`containerObjectName`), so it runs the reducer of each of
 * the attempt's graphs in turn, and the shared objects then serve the next job's attempt. What
 * it is doing for the attempt it serves is one value, `Reducer`.
 */
import { DurableObject } from "cloudflare:workers";
import { errorClassOfCode, errorReceipt, WcolError, type ErrorReceipt } from "../../../src/runtime/error-class.ts";
import { DEFAULT_CONTAINER_INSTANCE, type ContainerInstance } from "./containers.ts";
import { coloOnce } from "../colo.ts";
import { attemptKey } from "../../../src/runtime/coordinator/unit-claims.ts";
import { isSharedJob } from "../job-id.ts";
import { wholeSetting } from "../setting.ts";
import { KeptContainer } from "./kept-container.ts";
import { raceTimeout } from "../timeout.ts";
import { createNodeWasm } from "../wasm.ts";
import { coordinatorHeartbeat } from "./heartbeat.ts";
import { refuseScanEdge } from "./reducer.ts";
import { exportReducerOutput } from "./reducer-export.ts";
import type { PreparedOutput, ReducerNode, ReducerPlacementFacts } from "./types.ts";
import type { AcceptEdgeParams, CompleteScanParams, GraphTaskEnv, PrepareTaskHandle, PrepareTaskParams } from "./types.ts";
import { sameNodeAttempt, type AttemptGraph, type JobAttempt } from "./session.ts";
import { deferred } from "../../../src/runtime/concurrency.ts";

const READY_TIMEOUT_MS = 30_000;
const READY_POLL_MS = 100;
/** How long an abort waits for the reducer to say whether it had failed. */
const STATUS_TIMEOUT_MS = 1_000;
/** No reducer attempt runs this long; one still running is stopped. */
const DEADLINE_MS = 30 * 60 * 1000;

/** The failure `answer` reports, if it is a failed reducer's status: `error <class code>: <why>`. */
function reducerFailure(answer: string): WcolError | undefined {
  const [, code, why] = /^error (\d+): (.*)$/s.exec(answer) ?? [];
  return code ? new WcolError(errorClassOfCode(Number(code)), `container reducer: ${why}`) : undefined;
}

type Step = AttemptGraph["step"];

/** What a reducer's container runs on, and how long it took to answer, from `start`. */
type Placed = { readonly instance: ContainerInstance; readonly readyMs: number };

/**
 * What a container reducer object is doing. One container at a time, for one graph of its
 * attempt (`step`):
 *
 *     idle ──> starting ──> running ──> done ──> starting, for the next graph
 *                 └────────────┴─────────┴──> ended
 */
export type Reducer =
  /** Nothing was prepared here yet. */
  | { readonly kind: "idle" }
  /** `step`'s container is coming up, for the task at plan slot `slot`. */
  | { readonly kind: "starting"; readonly step: Step; readonly slot: number }
  /**
   * `step`'s reducer takes its edges and sends its output. `taken`: the inputs given an edge or
   * marked absent; a finished scan that sent none is marked absent. `stopBeating` stops its
   * heartbeat (`beatWhileRunning`).
   */
  | {
      readonly kind: "running";
      readonly step: Step;
      readonly slot: number;
      readonly placed: Placed;
      readonly inputs: number;
      readonly taken: Set<number>;
      readonly stopBeating: () => void;
    }
  /** `step`'s reader has had its output, and its container is let go. */
  | { readonly kind: "done"; readonly step: Step; readonly placed: Placed }
  /** The attempt ended here, for `cause`: aborted, failed, or past its deadline. Nothing starts again. */
  | { readonly kind: "ended"; readonly cause: unknown };

type Starting = Extract<Reducer, { kind: "starting" }>;
type Running = Extract<Reducer, { kind: "running" }>;

const graphName = (step: Step): string => (step === undefined ? "the last graph" : `step ${step}`);

/** Whether graph `step` runs before graph `other`: an attempt's steps run in order, then its last graph. */
const runsBefore = (step: Step, other: Step): boolean => (step ?? Infinity) < (other ?? Infinity);

/** `reducer` as `step`'s prepare begins. Only an object with no container to run takes one. Pure. */
export function startStep(reducer: Reducer, { step, slot }: Pick<PrepareTaskParams, "step" | "slot">): Starting {
  switch (reducer.kind) {
    case "idle":
    case "done":
      return { kind: "starting", step, slot };
    case "starting":
    case "running":
      throw new WcolError("retryable", `container reducer is busy with ${graphName(reducer.step)}; asked to prepare ${graphName(step)}`);
    case "ended":
      throw reducer.cause;
  }
}

/**
 * What a call for `step`'s reducer finds. The reducer, once it runs. `wait`: scans start
 * alongside reducer setup, so an edge can come before its graph's reducer is prepared here,
 * while this object still starts, runs or remembers a graph before it. `over`: that reducer's
 * reader has had its output, or this object has gone on to a later graph. Throws why the
 * attempt ended here, if it has. Pure.
 */
export function reducerOf(reducer: Reducer, step: Step): Running | "wait" | "over" {
  if (reducer.kind === "idle") return "wait";
  if (reducer.kind === "ended") throw reducer.cause;
  if (runsBefore(step, reducer.step)) return "over";
  if (reducer.step !== step) return "wait";
  switch (reducer.kind) {
    case "starting":
      return "wait";
    case "running":
      return reducer;
    case "done":
      return "over";
  }
}

/** Where the reducer that runs here, or last had its output read, is. Pure. */
export function placedOf(reducer: Reducer): Placed {
  if (reducer.kind === "running" || reducer.kind === "done") return reducer.placed;
  throw new WcolError("retryable", `container reducer is ${reducer.kind}: it has no container to place`);
}

export class WcolReducer extends DurableObject<GraphTaskEnv> implements ReducerNode {
  /** Every change of it goes through `become`. */
  private reducer: Reducer = { kind: "idle" };
  /** Settles when `reducer` next changes: the calls waiting for their graph's reducer look again. */
  private changed = deferred();
  /** This attempt's first failure here, for the abort that follows it. */
  private failure: ErrorReceipt | undefined;
  private readonly kept = new KeptContainer(this.ctx);
  /** The attempt this object serves. */
  private serving: JobAttempt | undefined;
  /** The attempts that have ended here, by `attemptKey`: their late calls fail. */
  private readonly served = new Set<string>();

  private hasServed(attempt: JobAttempt): boolean {
    return this.served.has(attemptKey(attempt.jobId, attempt.executionAttempt));
  }

  private serves(attempt: JobAttempt): boolean {
    return this.serving !== undefined && sameNodeAttempt(this.serving, attempt);
  }

  /**
   * Serve `attempt` from here on. The shared objects serve one job at a time, so an attempt not
   * seen before ends whatever is left here of the last one.
   */
  private serve(attempt: JobAttempt): void {
    if (this.serves(attempt)) return;
    const { jobId, executionAttempt } = attempt;
    if (this.hasServed(attempt)) throw new WcolError("retryable", `attempt ${executionAttempt} of ${jobId} has ended on this container reducer`);
    if (this.serving) {
      const { kind } = this.reducer;
      this.end(new WcolError("retryable", "a later job took this container reducer"));
      if (kind === "starting" || kind === "running") void this.kept.release(this.idleMs());
      this.served.add(attemptKey(this.serving.jobId, this.serving.executionAttempt));
    }
    this.serving = { jobId, executionAttempt };
    this.failure = undefined;
    this.become({ kind: "idle" });
  }

  /** How long a container let go now is kept: only the shared objects have a next job, and it starts on those of a first attempt. */
  private idleMs(): number {
    const { serving } = this;
    const hasNext = serving !== undefined && isSharedJob(serving.jobId) && serving.executionAttempt === 1;
    return hasNext ? 1000 * wholeSetting(this.env, "WCOL_CONTAINER_IDLE_SECONDS", 300, 0) : 0;
  }

  private become(next: Reducer): void {
    this.reducer = next;
    const { resolve } = this.changed;
    this.changed = deferred();
    resolve();
  }

  /**
   * `starting` is still what this object is doing. Asked after each await of a prepare: an abort
   * or the deadline that came meanwhile found no container to stop, and must not get one.
   */
  private requireStill(starting: Starting): void {
    if (this.reducer === starting) return;
    throw this.reducer.kind === "ended" ? this.reducer.cause : new WcolError("bug", `container reducer went from starting to ${this.reducer.kind}`);
  }

  async prepareTask(params: PrepareTaskParams): Promise<PrepareTaskHandle> {
    const { step, slot, inputs } = params;
    this.serve(params);
    const starting = startStep(this.reducer, params);
    this.become(starting);
    let placed: Placed;
    try {
      await this.ctx.storage.setAlarm(Date.now() + DEADLINE_MS);
      placed = await this.startContainer(starting, params.containerInstance ?? DEFAULT_CONTAINER_INSTANCE);
      await this.reducerCall(`/start?inputs=${inputs}`, {
        method: "POST",
        // The program arrived over RPC, so it owns its buffer.
        body: params.program as Uint8Array<ArrayBuffer>,
      });
      this.requireStill(starting);
    } catch (error) {
      // The object is a later job's by now, and so are its container and its alarm.
      if (!this.serves(params)) throw error;
      // A failed prepare is reported by prepare itself; the edges waiting for it see it too.
      // One that an abort or the deadline cut off fails for them, as the attempt ended.
      const cause = this.end(error);
      await this.letGo();
      throw cause;
    }
    const running: Running = { kind: "running", step, slot, placed, inputs, taken: new Set(), stopBeating: this.beatWhileRunning(params) };
    // The output request is opened before scans are let in, so it is waiting when they send.
    const output = this.output(running);
    const body = params.output.kind === "parquet" ? this.exported(output, params.taskId, params.output) : output;
    this.become(running);
    return { ready: true, invokedSlots: [slot], body };
  }

  /**
   * Run `use` on the reducer of `graph`'s step, once this object runs it or its reader has had its output.
   * `use` starts in the same turn as the last look, so the reducer cannot stop between them.
   */
  private async withReducer<T>(graph: AttemptGraph, use: (reducer: Running | "over") => T | Promise<T>): Promise<T> {
    for (;;) {
      // Again after each wait: a later job may have taken this object meanwhile.
      this.serve(graph);
      const found = reducerOf(this.reducer, graph.step);
      if (found !== "wait") return use(found);
      await this.changed.promise;
    }
  }

  /**
   * An exporting reducer's body: the receipt of the objects it wrote, `{ objects }`, once the
   * container's output has been exported here as a node reducer exports its own
   * (`exportReducerOutput`). The container has no R2 binding, so its rows are uploaded from
   * this object.
   */
  private exported(
    output: ReadableStream<Uint8Array>,
    taskId: number,
    target: Extract<PreparedOutput, { kind: "parquet" }>,
  ): ReadableStream<Uint8Array> {
    const objects = exportReducerOutput(this.env, createNodeWasm, taskId, target, (write) =>
      output.pipeTo(new WritableStream({ write: (chunk) => write(0, chunk) })),
    );
    this.ctx.waitUntil(objects.catch((error: unknown) => this.noteFailure(error)));
    return new ReadableStream<Uint8Array>({
      async pull(controller) {
        controller.enqueue(new TextEncoder().encode(JSON.stringify({ objects: await objects })));
        controller.close();
      },
    });
  }

  async reach(): Promise<void> {}

  async placement(): Promise<ReducerPlacementFacts> {
    // Read before the wait: the reducer may end meanwhile.
    const placed = placedOf(this.reducer);
    return { colo: await coloOnce(), runtime: "container", ...placed };
  }

  async acceptEdge(params: AcceptEdgeParams): Promise<{ accepted: true }> {
    const { step, scanIndex, stream } = params;
    try {
      await this.withReducer(params, (reducer) => {
        if (reducer === "over") throw new WcolError("retryable", `container reducer of ${graphName(step)} has ended; it takes no edge`);
        reducer.taken.add(scanIndex);
        return this.reducerCall(`/input/${scanIndex}`, { method: "PUT", body: stream });
      });
    } catch (error) {
      refuseScanEdge(stream);
      throw error;
    }
    return { accepted: true };
  }

  async completeScan(params: CompleteScanParams): Promise<void> {
    // A reducer whose output ended had every input, given or absent: a late mark has nothing to do.
    await this.withReducer(params, (reducer) => (reducer === "over" ? undefined : this.markAbsent(reducer, params.scanIndex)));
  }

  async sealInputs(params: AttemptGraph): Promise<void> {
    await this.withReducer(params, async (reducer) => {
      if (reducer === "over") return;
      for (let scan = 0; scan < reducer.inputs; scan++) await this.markAbsent(reducer, scan);
    });
  }

  async abortAttempt(params: JobAttempt & { error?: string }): Promise<ErrorReceipt | undefined> {
    // Another job has the object: this attempt has nothing here, and gets nothing if it comes yet.
    if (this.serving && !this.serves(params)) {
      this.served.add(attemptKey(params.jobId, params.executionAttempt));
      return undefined;
    }
    this.serve(params);
    const { kind } = this.reducer;
    // Edges waiting for a reducer fail now, not after the look at its status.
    this.end(new WcolError("retryable", `attempt aborted: ${params.error ?? "no reason"}`));
    // A scan the failed reducer cut off can bring the abort before the reducer's output ends.
    if (!this.failure && kind === "running") {
      const status = await raceTimeout(this.reducerCall("/status"), STATUS_TIMEOUT_MS);
      if (!this.serves(params)) return undefined;
      const failed = status.kind === "ok" ? reducerFailure(status.value) : undefined;
      if (failed) this.noteFailure(failed);
    }
    // Read before the container is let go, which fails what still reads from it.
    const failure = this.failure;
    await this.letGo();
    return failure;
  }

  private noteFailure(error: unknown): void {
    this.failure ??= errorReceipt(error);
  }

  /**
   * The container has been idle for its time, and stops. Or the deadline: a container found
   * running stops now, and the attempt of a reducer that is late ends. Between an attempt's
   * graphs (`done`) there is no reducer to be late: the next graph's is prepared as if the alarm
   * had not fired.
   */
  async alarm(): Promise<void> {
    if (await this.kept.waiting()) {
      // One that a reducer is about to take has that reducer's alarm by now.
      if (this.reducer.kind !== "starting" && this.reducer.kind !== "running") await this.kept.stop();
      return;
    }
    const { reducer } = this;
    if (this.kept.running) {
      // No slot is known of a container that an earlier instance of this object left.
      const slot = reducer.kind === "starting" || reducer.kind === "running" ? reducer.slot : undefined;
      console.warn(JSON.stringify({ event: "container_reducer_deadline", slot, ms: DEADLINE_MS }));
    }
    switch (reducer.kind) {
      // Only a prepare sets the alarm: one that finds nothing prepared is an earlier instance's
      // of this object, whose reducer went with it. The edges that wait here wait for nothing.
      case "idle":
      case "starting":
      case "running": {
        const late = new WcolError("retryable", `container reducer passed its ${DEADLINE_MS} ms deadline`);
        this.noteFailure(late);
        this.end(late);
        break;
      }
      case "done":
      case "ended":
        break;
    }
    await this.kept.stop();
  }

  /**
   * A request whose answer is short. The body is always read: an unread one keeps its
   * connection open, and a Durable Object has only six, which the edges need.
   */
  private async reducerCall(path: string, init?: RequestInit): Promise<string> {
    const response = await this.kept.fetch(path, init);
    const text = await response.text();
    if (!response.ok) throw reducerFailure(text) ?? new WcolError("retryable", `container reducer ${path}: ${response.status} ${text}`);
    return text;
  }

  /** The kept container for `starting`, or a fresh one once its reducer answers on its port. */
  private async startContainer(starting: Starting, instance: ContainerInstance): Promise<Placed> {
    const startedAt = Date.now();
    if (await this.kept.take(instance, () => this.requireStill(starting))) {
      const readyMs = Date.now() - startedAt;
      console.log(JSON.stringify({ event: "container_reducer_reused", slot: starting.slot, instance, ms: readyMs }));
      return { instance, readyMs };
    }
    await this.kept.start(instance, (error) => {
      // Only an exit while this object starts or runs a reducer is news: a crash or an
      // out-of-memory kill. One it stopped itself was sent SIGKILL (exit 137).
      const { kind } = this.reducer;
      if (kind === "starting" || kind === "running") console.log(JSON.stringify({ event: "container_reducer_exit", error: String(error) }));
    });
    for (;;) {
      const ready = await this.reducerCall("/health").then(() => true, () => false);
      this.requireStill(starting);
      if (ready) break;
      if (Date.now() - startedAt > READY_TIMEOUT_MS) throw new WcolError("retryable", `container reducer not ready after ${READY_TIMEOUT_MS} ms`);
      await new Promise((resolve) => setTimeout(resolve, READY_POLL_MS));
    }
    const readyMs = Date.now() - startedAt;
    console.log(JSON.stringify({ event: "container_reducer_ready", slot: starting.slot, instance, ms: readyMs }));
    return { instance, readyMs };
  }

  /**
   * Beat for the reducer whenever its engine has moved since the last look (`GET /progress`):
   * the container cannot reach the coordinator, and a reducer merging spilled runs sends
   * nothing else for minutes. Looks twice per interval, one look at a time.
   */
  private beatWhileRunning({ jobId, executionAttempt, heartbeatMs }: PrepareTaskParams): () => void {
    // Not `params` below: the closure outlives the attempt, and would hold its program.
    const beat = coordinatorHeartbeat(this.env, { jobId, executionAttempt }, heartbeatMs);
    let seen = 0;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const look = async (): Promise<void> => {
      // A container that does not answer has not moved.
      const steps = Number(await this.reducerCall("/progress").catch(() => "0"));
      if (steps > seen) {
        seen = steps;
        beat();
      }
      if (!stopped) timer = setTimeout(look, heartbeatMs / 2);
    };
    timer = setTimeout(look, heartbeatMs / 2);
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }

  private async markAbsent({ taken }: Running, scanIndex: number): Promise<void> {
    if (taken.has(scanIndex)) return;
    taken.add(scanIndex);
    await this.reducerCall(`/absent/${scanIndex}`, { method: "POST" });
  }

  /**
   * `running`'s output, streamed as the finalizer reads it: one chunk per pull, so the
   * container waits for a slow reader instead of this object buffering its output. Once it
   * ends the reducer's status decides success; then, or on cancel, the container is let go.
   */
  private output(running: Running): ReadableStream<Uint8Array> {
    // Requested now, so the output request is open before scans are let in.
    const response = this.kept.fetch("/output");
    response.catch(() => undefined);
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    return new ReadableStream<Uint8Array>(
      {
        pull: async (controller) => {
          try {
            reader ??= (await response).body?.getReader();
            if (!reader) throw new WcolError("retryable", "container reducer sent no output");
            const { value, done } = await reader.read();
            if (!done) {
              controller.enqueue(value);
              return;
            }
            const status = await this.reducerCall("/status");
            if (!status.startsWith("ok")) throw reducerFailure(status) ?? new WcolError("retryable", `container reducer: ${status}`);
            console.log(JSON.stringify({ event: "container_reducer_done", slot: running.slot, status }));
            controller.close();
            await this.stop(running);
          } catch (error) {
            controller.error(error);
            // A read that a cancel or an abort cut off fails for them, not for the reducer.
            if (this.reducer !== running) return;
            this.noteFailure(error);
            await this.stop(running, { kind: "ended", cause: error });
          }
        },
        cancel: async (reason) => {
          await reader?.cancel(reason).catch(() => undefined);
          // Its reader wants no more. If the attempt failed, the abort that follows says so.
          await this.stop(running);
        },
      },
      { highWaterMark: 0 },
    );
  }

  /** The attempt ends here, whatever this object is doing. Final: it keeps its first cause, which is returned. */
  private end(cause: unknown): unknown {
    const { reducer } = this;
    if (reducer.kind === "ended") return reducer.cause;
    if (reducer.kind === "running") reducer.stopBeating();
    this.become({ kind: "ended", cause });
    return cause;
  }

  /** This object's reducer is over: its container waits for the next, or stops, and the alarm is for that. */
  private async letGo(): Promise<void> {
    const ended = this.reducer;
    const idleMs = this.idleMs();
    const freed = this.kept.release(idleMs);
    if (idleMs > 0) {
      await this.ctx.storage.setAlarm(Date.now() + idleMs, { allowUnconfirmed: true }).catch(() => undefined);
      return;
    }
    await freed;
    // The next graph's reducer may be starting by now: the deadline is then its own.
    if (this.reducer === ended) await this.ctx.storage.deleteAlarm().catch(() => undefined);
  }

  /**
   * `running`'s output is over: it stops as `next`, its reader having had its output unless told
   * otherwise, and lets its container go. Nothing, if it was stopped before.
   */
  private async stop(running: Running, next: Reducer = { kind: "done", step: running.step, placed: running.placed }): Promise<void> {
    if (this.reducer !== running) return;
    running.stopBeating();
    this.become(next);
    await this.letGo();
  }
}
