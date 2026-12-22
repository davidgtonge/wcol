/** Where a stream pool's time goes. The pool writes it and decides nothing by it. */

/**
 * Where a pool's wall time went. Step and completion time is sync Wasm work;
 * `readBusyMs` is wall time with at least one host read in flight. Workers clocks stand
 * still during sync Wasm, so CPU time is read as wall time minus the idle split: a host
 * read in flight, output not yet taken by its consumer, or neither (waiting on input).
 */
export type PoolProfile = {
  idleReadMs: number;
  idleOutputMs: number;
  idleInputMs: number;
  /** Output ports still holding bytes, summed over idle exits on output. */
  idleOutputPorts: number;
  idleOutputExits: number;
  /** Bytes copied into ingress ports and out of egress ports. */
  inputBytes: number;
  outputBytes: number;
  stepMs: number;
  completeMs: number;
  reads: number;
  readBytes: number;
  readMs: number;
  readBusyMs: number;
  maxInFlight: number;
  firstReadAt: number;
  lastReadAt: number;
};

/** Step counts and the time profile, for the task and scan profile logs. */
export type PoolStats = {
  readonly steps: number;
  readonly maxStepMs: number;
  /** Longest synchronous stretch between event-loop yields. */
  readonly maxSyncMs: number;
  readonly profile: PoolProfile;
};

export type PoolTiming = ReturnType<typeof createPoolTiming>;

export function createPoolTiming(inputs: number) {
  const profile: PoolProfile = {
    idleReadMs: 0,
    idleOutputMs: 0,
    idleInputMs: 0,
    idleOutputPorts: 0,
    idleOutputExits: 0,
    inputBytes: 0,
    outputBytes: 0,
    stepMs: 0,
    completeMs: 0,
    reads: 0,
    readBytes: 0,
    readMs: 0,
    readBusyMs: 0,
    maxInFlight: 0,
    firstReadAt: 0,
    lastReadAt: 0,
  };
  let steps = 0;
  let maxStepMs = 0;
  let maxSyncMs = 0;
  let syncSince = 0;
  /** What the loop rests on, and since when; undefined while it runs. */
  let idle: { since: number; on: "idleReadMs" | "idleOutputMs" | "idleInputMs" } | undefined;
  let inFlight = 0;
  /** When the first of the reads in flight began. */
  let busySince = 0;
  let openInputs = inputs;
  let inputsEndedAt: number | undefined;

  return {
    /** The step loop runs again: what it waited on is over, and a synchronous stretch begins. */
    runs(): void {
      syncSince = performance.now();
      if (idle) profile[idle.on] += syncSince - idle.since;
      idle = undefined;
    },
    /** The loop has nothing to do. `portsHeld` counts the output ports not yet read. */
    rests(portsHeld: () => number): void {
      const held = inFlight > 0 ? 0 : portsHeld();
      if (held > 0) {
        profile.idleOutputPorts += held;
        profile.idleOutputExits += 1;
      }
      const on = inFlight > 0 ? "idleReadMs" : held > 0 ? "idleOutputMs" : "idleInputMs";
      idle = { since: performance.now(), on };
    },
    /** A step that began at `started` is done. */
    stepped(started: number): void {
      const ms = performance.now() - started;
      steps += 1;
      profile.stepMs += ms;
      maxStepMs = Math.max(maxStepMs, ms);
    },
    /** The loop lets other work in, and then has the thread back. */
    yields(): void {
      maxSyncMs = Math.max(maxSyncMs, performance.now() - syncSince);
    },
    resumes(): void {
      syncSince = performance.now();
    },
    /** A host read begins; its start is `readSettled`'s to have back. */
    readStarts(): number {
      const started = performance.now();
      if (inFlight === 0) busySince = started;
      inFlight += 1;
      profile.maxInFlight = Math.max(profile.maxInFlight, inFlight);
      profile.reads += 1;
      if (profile.firstReadAt === 0) profile.firstReadAt = Date.now();
      return started;
    },
    readSettled(started: number): void {
      const now = performance.now();
      profile.readMs += now - started;
      inFlight -= 1;
      if (inFlight === 0) profile.readBusyMs += now - busySince;
      profile.lastReadAt = Date.now();
    },
    readLanded(bytes: number): void {
      profile.readBytes += bytes;
    },
    /** Wasm has a landed read, given to it from `started`. */
    readTaken(started: number): void {
      profile.completeMs += performance.now() - started;
    },
    inputTaken(bytes: number): void {
      profile.inputBytes += bytes;
    },
    outputSent(bytes: number): void {
      profile.outputBytes += bytes;
    },
    /** One more of the pool's inputs has ended or been sealed. */
    inputEnds(): void {
      openInputs -= 1;
      if (openInputs === 0) inputsEndedAt = Date.now();
    },
    /** Epoch ms when every input had; undefined until then. */
    inputsEndedAt: (): number | undefined => inputsEndedAt,
    stats: (): PoolStats => ({
      steps,
      maxStepMs,
      maxSyncMs,
      profile: {
        ...profile,
        stepMs: Math.round(profile.stepMs),
        completeMs: Math.round(profile.completeMs),
        readMs: Math.round(profile.readMs),
        readBusyMs: Math.round(profile.readBusyMs),
        idleReadMs: Math.round(profile.idleReadMs),
        idleOutputMs: Math.round(profile.idleOutputMs),
        idleInputMs: Math.round(profile.idleInputMs),
      },
    }),
  };
}
