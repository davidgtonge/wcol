import assert from "node:assert/strict";
import { test } from "node:test";
import { stepAsk, type StepAsk } from "../src/runtime/host/pool-step.ts";
import { FAILED, FINISHED, PARKED, PROGRESS, RUNNABLE, SPILL } from "./helpers/scripted-pool.ts";

test("what a step asks of its host", () => {
  const [none, put, grow] = [0, 5, 8];
  const cases: [status: number, spillOp: number, readLength: number, StepAsk][] = [
    [RUNNABLE, none, 0, "wait"],
    [RUNNABLE | PROGRESS, none, 0, "progress"],
    // A read on offer is started whether or not the step got anywhere.
    [RUNNABLE, none, 64, "read"],
    [RUNNABLE | PROGRESS, none, 64, "read"],
    [RUNNABLE | SPILL, put, 0, "spill"],
    [RUNNABLE | PROGRESS | SPILL, grow, 0, "grow"],
    // A spill operation comes before a read.
    [RUNNABLE | SPILL, put, 64, "spill"],
    [RUNNABLE | SPILL, grow, 64, "grow"],
    // One due that the step did not raise is not the step's to ask.
    [RUNNABLE, put, 0, "wait"],
    // An end comes before all else, and a failure before the other ends.
    [FINISHED | PROGRESS, none, 64, "finished"],
    [PARKED | PROGRESS | SPILL, put, 64, "parked"],
    [FAILED | PROGRESS | SPILL, grow, 64, "failed"],
    [FAILED | FINISHED | PARKED, none, 0, "failed"],
  ];
  for (const [status, spillOp, readLength, ask] of cases) {
    assert.equal(stepAsk(status, spillOp, readLength), ask, `status ${status}, op ${spillOp}, read ${readLength}`);
  }
});
