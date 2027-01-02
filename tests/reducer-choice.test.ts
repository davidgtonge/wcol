/** Where a job's reducers run, and the budget container reducers plan with. */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import {
  chooseReducers,
  CONTAINER_REDUCERS,
  containerPlanKnobs,
  parseReducerRequest,
} from "../cloudflare/src/coordinator/reducer-choice.ts";
import { containerGroupBytes } from "../cloudflare/src/node/containers.ts";

const MIB = 1024 * 1024;
const auto = { runtime: "auto", instance: "basic" } as const;

describe("reducer choice", () => {
  it("defaults to auto on basic containers", () => {
    assert.deepEqual(parseReducerRequest({}), auto);
    assert.deepEqual(parseReducerRequest({ reducers: "container", reducerInstance: "lite" }), { runtime: "container", instance: "lite" });
    assert.deepEqual(parseReducerRequest({ reducerInstance: "huge" }), {
      error: "reducerInstance must be one of lite, basic, standard-1, standard-2, standard-3, standard-4",
    });
  });

  it("starts containers for hash reducers, and nothing for a job without them", () => {
    assert.equal(chooseReducers(auto, { hashed: false, containers: true }).runtime, "node");
    assert.deepEqual(chooseReducers(auto, { hashed: true, containers: true }), { runtime: "container", instance: "basic", reason: "the plan has hash reducers" });
  });

  it("keeps hash reducers on Durable Objects where the deployment has no containers", () => {
    assert.deepEqual(chooseReducers(auto, { hashed: true, containers: false }), { runtime: "node", reason: "this deployment has no containers" });
  });

  it("honours an explicit runtime whatever the plan", () => {
    assert.equal(chooseReducers({ runtime: "node", instance: "basic" }, { hashed: true, containers: true }).runtime, "node");
    assert.equal(chooseReducers({ runtime: "container", instance: "basic" }, { hashed: false, containers: true }).runtime, "container");
  });

  it("plans container reducers with the instance's budget and the measured count", () => {
    const planned = containerPlanKnobs({}, "basic");
    assert.equal(planned.targetGroupBytes, 896 * MIB);
    assert.equal(planned.preferredReducers, CONTAINER_REDUCERS);
    assert.equal(containerPlanKnobs({ targetGroupBytes: 1024 }, "basic").targetGroupBytes, 1024);
  });

  it("sizes a container's budget as its memory less 128 MiB", () => {
    assert.equal(containerGroupBytes("basic"), 896 * MIB);
    assert.equal(containerGroupBytes("lite"), 128 * MIB);
    assert.equal(containerGroupBytes("standard-1"), 3968 * MIB);
  });
});
