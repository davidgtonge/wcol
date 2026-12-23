/**
 * The graph as the runner drives it (`graphShape`): every shape the planner makes for a query
 * job, and the shapes no host runs, refused before any task starts.
 */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { COORDINATOR_SLOT, type ExecutionEdge } from "../src/runtime/coordinator/execution-graph.ts";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";
import { graphShape } from "../src/runtime/coordinator/run-graph.ts";

const scan = new Uint8Array([0xff, 1, 0, 0, 0, 19]);
const reducer = new Uint8Array([0xff, 1, 0, 0, 0, 18]);
/** A finaliser whose input is `input`: 0 merges, 1 streams one reducer's groups (a shard export). */
const finaliser = (input: number) => new Uint8Array([0xff, 1, 0, 0, 0, 20, 1, 0, 0, 0, input]);

function graph(slots: readonly [number, Uint8Array][], edges: readonly ExecutionEdge[], rootTaskId: number): GraphPlan {
  return {
    kind: "graph",
    tasks: slots.map(([slot, program], id) => ({ id, slot, program, requestCount: 0, fetchedBytes: 0 })),
    edges: [...edges],
    rootTaskId,
    rootOutput: "rows",
    finalizer: { kind: "none" },
    resultColumns: new Uint8Array(),
  };
}

const whole = (from: number, to: number): ExecutionEdge => ({ from, to, transport: "do_rpc_wcs" });
const part = (from: number, to: number, partition: number): ExecutionEdge => ({ from, to, transport: "do_rpc_wcs", partition });

/** Two scans hashing into two reducers on slots 2 and 3. */
const hashEdges = [part(0, 2, 0), part(0, 3, 1), part(1, 2, 0), part(1, 3, 1)];

describe("graphShape", () => {
  it("runs a gather's scans into its root, a consumer that writes out of the graph", () => {
    const shape = graphShape(graph([[0, scan], [1, scan], [2, finaliser(0)]], [whole(0, 2), whole(1, 2)], 2));
    assert.deepEqual(
      shape.scans.map((item) => item.output),
      [0, 1].map(() => ({ kind: "edges", destinations: [{ partition: 0, slot: 2, taskId: 2 }] })),
    );
    assert.deepEqual(shape.tiers.flat().map((item) => [item.task.taskId, item.output.kind]), [[2, "sink"]]);
    assert.equal(shape.finalizer, null);
  });

  it("runs a colocated gather the same way, both tasks on the coordinator's slot", () => {
    const shape = graphShape(graph([[COORDINATOR_SLOT, scan], [COORDINATOR_SLOT, finaliser(0)]], [{ ...whole(0, 1), transport: "colocated" }], 1));
    assert.equal(shape.scans.length, 1);
    assert.deepEqual(shape.tiers.flat().map((item) => item.output.kind), ["sink"]);
  });

  it("streams hash reducers into the finalizer, each on the port of its edge", () => {
    const plan = graph(
      [[0, scan], [1, scan], [2, reducer], [3, reducer], [COORDINATOR_SLOT, finaliser(0)]],
      [...hashEdges, whole(3, 4), whole(2, 4)],
      4,
    );
    const shape = graphShape(plan);
    assert.deepEqual(shape.scans[0]?.output, {
      kind: "edges",
      destinations: [
        { partition: 0, slot: 2, taskId: 2 },
        { partition: 1, slot: 3, taskId: 3 },
      ],
    });
    assert.deepEqual(
      shape.tiers.flat().map((item) => [item.task.taskId, item.output]),
      [
        [2, { kind: "finalizer", port: 1 }],
        [3, { kind: "finalizer", port: 0 }],
      ],
    );
    assert.deepEqual(shape.finalizer && [shape.finalizer.task.taskId, shape.finalizer.inputs], [4, 2]);
  });

  it("runs each shard export as its reducer's output, under the export's own task id", () => {
    const plan = graph(
      [[0, scan], [1, scan], [2, reducer], [3, reducer], [2, finaliser(1)], [3, finaliser(1)]],
      [...hashEdges, whole(2, 4), whole(3, 5)],
      4,
    );
    const shape = graphShape(plan);
    assert.deepEqual(
      shape.tiers.flat().map((item) => [item.task.taskId, item.output.kind, item.output.kind === "export" ? item.output.taskId : null]),
      [
        [2, "export", 4],
        [3, "export", 5],
      ],
    );
    assert.equal(shape.finalizer, null);
  });

  it("runs range workers as consumers that write out of the graph", () => {
    const shape = graphShape(graph([[0, scan], [1, scan], [2, finaliser(0)], [3, finaliser(0)]], hashEdges, 2));
    assert.deepEqual(shape.tiers.flat().map((item) => item.output.kind), ["sink", "sink"]);
  });

  it("runs a join's tasks into the reducers they hash to, a second tier with an input for each", () => {
    const join = new Uint8Array([0xff, 1, 0, 0, 0, 21]);
    const tasks: [number, Uint8Array][] = [[0, scan], [1, scan], [2, join], [3, join], [4, reducer], [5, reducer], [COORDINATOR_SLOT, finaliser(0)]];
    const edges = [...hashEdges, part(2, 4, 0), part(2, 5, 1), part(3, 4, 0), part(3, 5, 1), whole(4, 6), whole(5, 6)];
    const shape = graphShape(graph(tasks, edges, 6));
    const destinations = [
      { partition: 0, slot: 4, taskId: 4 },
      { partition: 1, slot: 5, taskId: 5 },
    ];
    assert.deepEqual(
      shape.tiers.map((tier) => tier.map((item) => [item.task.taskId, item.inputs, item.output])),
      [
        [
          [2, 2, { kind: "edges", input: 0, destinations }],
          [3, 2, { kind: "edges", input: 1, destinations }],
        ],
        [
          [4, 2, { kind: "finalizer", port: 0 }],
          [5, 2, { kind: "finalizer", port: 1 }],
        ],
      ],
    );
    assert.deepEqual(shape.finalizer?.inputs, 2);
    // A reducer one join does not reach.
    assert.throws(() => graphShape(graph(tasks, edges.filter((edge) => !(edge.from === 3 && edge.to === 5)), 6)), /takes 1 edges from 2 tasks/);
  });

  it("runs tasks without edges, and a lone root, as scans into their sinks", () => {
    assert.deepEqual(graphShape(graph([[0, scan], [1, scan]], [], 0)).scans.map((item) => item.output.kind), ["sink", "sink"]);
    const alone = graphShape(graph([[COORDINATOR_SLOT, finaliser(0)]], [], 0));
    assert.deepEqual([alone.scans.length, alone.tiers.flat().length, alone.finalizer], [1, 0, null]);
  });

  it("refuses the shapes no host runs", () => {
    // A shard export on another slot, taking two reducers.
    assert.throws(
      () =>
        graphShape(
          graph([[0, scan], [1, scan], [2, reducer], [3, reducer], [4, finaliser(1)]], [...hashEdges, whole(2, 4), whole(3, 4)], 4),
        ),
      /shard export 4 takes 2 producers/,
    );
    // Two finalizers.
    assert.throws(
      () =>
        graphShape(
          graph(
            [[0, scan], [1, scan], [2, reducer], [3, reducer], [COORDINATOR_SLOT, finaliser(0)], [COORDINATOR_SLOT, finaliser(0)]],
            [...hashEdges, whole(2, 4), whole(3, 5)],
            4,
          ),
        ),
      /two finalizers/,
    );
    // A task fed by a finalizer.
    assert.throws(
      () => graphShape(graph([[0, scan], [1, finaliser(0)], [2, finaliser(0)], [3, finaliser(0)]], [whole(0, 1), whole(1, 2), whole(2, 3)], 3)),
      /deeper than/,
    );
    // A whole stream to two tasks.
    assert.throws(() => graphShape(graph([[0, scan], [1, finaliser(0)], [2, finaliser(0)]], [whole(0, 1), whole(0, 2)], 1)), /streams to 2 tasks/);
    // A consumer missing a scan's edge.
    assert.throws(() => graphShape(graph([[0, scan], [1, scan], [2, finaliser(0)]], [whole(0, 2)], 2)), /takes 1 edges from 2 tasks/);
  });
});
