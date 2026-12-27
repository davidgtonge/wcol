/**
 * A hash reducer in a Cloudflare Container: the native reducer (`rust/wcol-reducer-server`) with
 * dedicated memory and local-disk spill, behind the same RPC methods a node reducer answers.
 *
 * The container app uses the `durable_object` scheduling policy, so nothing is provisioned
 * until this object starts its container. One container per reducer per attempt: it starts on
 * `prepareTask` and is destroyed as soon as its output has been read or the attempt aborts.
 * The inactivity timeout is a backstop for a coordinator that disappears mid-job, and the
 * deadline alarm one for a container kept busy (and billed) by an attempt nobody ends.
 *
 * The object is one attempt's slot (`graphSlotObjectName`), so it runs the reducer of each of
 * the attempt's graphs in turn. What it is doing is one value, `Reducer`.
 */
import { DurableObject } from "cloudflare:workers";
import { errorClassOfCode, errorReceipt, WcolError, type ErrorReceipt } from "../../../src/runtime/error-class.ts";
import { DEFAULT_CONTAINER_INSTANCE, type ContainerInstance } from "./containers.ts";
import { coloOnce } from "../colo.ts";
import { raceTimeout } from "../timeout.ts";
import { createNodeWasm } from "../wasm.ts";
import { coordinatorHeartbeat } from "./heartbeat.ts";
import { refuseScanEdge } from "./reducer.ts";
import { exportReducerOutput } from "./reducer-export.ts";
import type { PreparedOutput, ReducerNode, ReducerPlacementFacts } from "./types.ts";
import type { AcceptEdgeParams, CompleteScanParams, GraphTaskEnv, PrepareTaskHandle, PrepareTaskParams } from "./types.ts";
import type { AttemptGraph, JobAttempt } from "./session.ts";
import { deferred } from "../../../src/runtime/concurrency.ts";

const REDUCER_PORT = 8080;
/** The `images` entry in `wrangler.node.toml`. */
const REDUCER_IMAGE = "reducer";
const READY_TIMEOUT_MS = 30_000;
const READY_POLL_MS = 100;
/** How long an abort waits for the reducer to say whether it had failed. */
const STATUS_TIMEOUT_MS = 1_000;
const BACKSTOP_IDLE_MS = 30_000;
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
  /** `step`'s reader has had its output, and its container is stopped. */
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
      // A failed prepare is reported by prepare itself; the edges waiting for it see it too.
      // One that an abort or the deadline cut off fails for them, as the attempt ended.
      const cause = this.end(error);
      await this.stopContainer();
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
   * Run `use` on `step`'s reducer, once this object runs it or its reader has had its output.
   * `use` starts in the same turn as the last look, so the reducer cannot stop between them.
   */
  private async withReducer<T>(step: Step, use: (reducer: Running | "over") => T | Promise<T>): Promise<T> {
    for (;;) {
      const found = reducerOf(this.reducer, step);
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

  async placement(): Promise<ReducerPlacementFacts> {
    // Read before the wait: the reducer may end meanwhile.
    const placed = placedOf(this.reducer);
    return { colo: await coloOnce(), runtime: "container", ...placed };
  }

  async acceptEdge(params: AcceptEdgeParams): Promise<{ accepted: true }> {
    const { step, scanIndex, stream } = params;
    try {
      await this.withReducer(step, (reducer) => {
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

  async completeScan({ step, scanIndex }: CompleteScanParams): Promise<void> {
    // A reducer whose output ended had every input, given or absent: a late mark has nothing to do.
    await this.withReducer(step, (reducer) => (reducer === "over" ? undefined : this.markAbsent(reducer, scanIndex)));
  }

  async sealInputs(params: AttemptGraph): Promise<void> {
    await this.withReducer(params.step, async (reducer) => {
      if (reducer === "over") return;
      for (let scan = 0; scan < reducer.inputs; scan++) await this.markAbsent(reducer, scan);
    });
  }

  async abortAttempt(params: JobAttempt & { error?: string }): Promise<ErrorReceipt | undefined> {
    // Edges waiting for a reducer fail now, not after the look at its status.
    this.end(new WcolError("retryable", `attempt aborted: ${params.error ?? "no reason"}`));
    // A scan the failed reducer cut off can bring the abort before the reducer's output ends.
    if (!this.failure && this.container().running) {
      const status = await raceTimeout(this.reducerCall("/status"), STATUS_TIMEOUT_MS);
      const failed = status.kind === "ok" ? reducerFailure(status.value) : undefined;
      if (failed) this.noteFailure(failed);
    }
    // Read before the container stops, which fails what still reads from it.
    const failure = this.failure;
    await this.stopContainer();
    return failure;
  }

  private noteFailure(error: unknown): void {
    this.failure ??= errorReceipt(error);
  }

  /**
   * The deadline: a container found running stops now, and the attempt of a reducer that is
   * late ends. Between an attempt's graphs (`done`) there is no reducer to be late: the next
   * graph's is prepared as if the alarm had not fired.
   */
  async alarm(): Promise<void> {
    const { reducer } = this;
    if (this.ctx.container?.running) {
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
    await this.stopContainer();
  }

  private container(): Container {
    const container = this.ctx.container;
    if (!container) throw new WcolError("bug", "WcolReducer has no container: check the containers entry in wrangler.node.toml");
    return container;
  }

  private reducerFetch(path: string, init?: RequestInit): Promise<Response> {
    return this.container().getTcpPort(REDUCER_PORT).fetch(`http://reducer${path}`, init);
  }

  /**
   * A request whose answer is short. The body is always read: an unread one keeps its
   * connection open, and a Durable Object has only six, which the edges need.
   */
  private async reducerCall(path: string, init?: RequestInit): Promise<string> {
    const response = await this.reducerFetch(path, init);
    const text = await response.text();
    if (!response.ok) throw reducerFailure(text) ?? new WcolError("retryable", `container reducer ${path}: ${response.status} ${text}`);
    return text;
  }

  /** Start a fresh container for `starting`, and wait until the reducer answers on its port. */
  private async startContainer(starting: Starting, instance: ContainerInstance): Promise<Placed> {
    const container = this.container();
    // A container still running here is one this object stops, or an earlier instance's.
    if (container.running) await container.destroy();
    const image = container.images[REDUCER_IMAGE];
    if (!image) throw new WcolError("bug", `no container image named ${REDUCER_IMAGE}`);
    this.requireStill(starting);
    const startedAt = Date.now();
    container.start({ image, instance, enableInternet: false });
    this.ctx.waitUntil(
      container.monitor().catch((error: unknown) => {
        // Only an exit while this object starts or runs this container's reducer is news: a crash
        // or an out-of-memory kill. One it stopped itself was sent SIGKILL (exit 137).
        const { reducer } = this;
        const live = (reducer.kind === "starting" || reducer.kind === "running") && reducer.step === starting.step;
        if (live) console.log(JSON.stringify({ event: "container_reducer_exit", error: String(error) }));
      }),
    );
    await container.setInactivityTimeout(BACKSTOP_IDLE_MS);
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
   * ends the reducer's status decides success; then, or on cancel, the container stops.
   */
  private output(running: Running): ReadableStream<Uint8Array> {
    // Requested now, so the output request is open before scans are let in.
    const response = this.reducerFetch("/output");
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

  /** Stop the container now: a running one is billed until it does. */
  private async stopContainer(): Promise<void> {
    const stopped = this.reducer;
    const container = this.container();
    if (container.running) await container.destroy().catch(() => undefined);
    // The next graph's reducer may be starting by now: the deadline is then its own.
    if (this.reducer === stopped) await this.ctx.storage.deleteAlarm().catch(() => undefined);
  }

  /**
   * `running`'s output is over: it stops as `next`, its reader having had its output unless told
   * otherwise, and its container with it. Nothing, if it was stopped before.
   */
  private async stop(running: Running, next: Reducer = { kind: "done", step: running.step, placed: running.placed }): Promise<void> {
    if (this.reducer !== running) return;
    running.stopBeating();
    this.become(next);
    await this.stopContainer();
  }
}
