import assert from "node:assert/strict";
import { test } from "node:test";
import { sharedJobId } from "../cloudflare/src/job-id.ts";
import { alarmDue, attemptSuperseded, checkDeploy, claimNode, containerObjectName, graphSlotObjectName, lastEndOf, releaseNode } from "../cloudflare/src/node/session.ts";

test("each job attempt names its own node objects", () => {
  assert.equal(graphSlotObjectName("j1", 2, 3), "graph:j1:a2:s3");
  assert.notEqual(graphSlotObjectName("j1", 1, 3), graphSlotObjectName("j1", 2, 3));
});

test("jobs on the shared objects have the same containers, until the next deploy, and nodes of their own", () => {
  const name = (jobId: string, deployId: string) => containerObjectName(sharedJobId(jobId), 1, 3, deployId);
  assert.equal(name("j1", "d1"), name("j2", "d1"));
  assert.notEqual(name("j1", "d1"), name("j1", "d2"));
  assert.notEqual(graphSlotObjectName(sharedJobId("j1"), 1, 3), graphSlotObjectName(sharedJobId("j2"), 1, 3));
  assert.equal(containerObjectName("own", 1, 3, "d1"), graphSlotObjectName("own", 1, 3));
});

test("a late cleanup cannot release a newer session", () => {
  const first = claimNode({ kind: "unclaimed" }, 1, { jobId: "j", executionAttempt: 1 });
  const ended = releaseNode(first, first.execution.id, "abortAttempt");
  assert.equal(ended.released, first);
  assert.equal(lastEndOf(ended.hold)?.reason, "abortAttempt");
  const second = claimNode(ended.hold, 2, { jobId: "j", executionAttempt: 2 });
  const stale = releaseNode(second, first.execution.id, "stream settled");
  assert.equal(stale.released, null);
  assert.equal(stale.hold, second);
  assert.equal(second.execution.executionAttempt, 2);
});

test("a node's hold remembers the execution that ended before the one it has", () => {
  assert.equal(lastEndOf({ kind: "unclaimed" }), null);
  const first = claimNode({ kind: "unclaimed" }, 1, { jobId: "j", executionAttempt: 1, step: 0 }, 10);
  assert.equal(first.before, null);
  assert.equal(first.ingress.session, null);
  const { hold } = releaseNode(first, 1, "stream settled", 20);
  assert.deepEqual(hold, { kind: "released", end: { id: 1, jobId: "j", executionAttempt: 1, step: 0, reason: "stream settled", at: 20 } });
  const second = claimNode(hold, 2, { jobId: "j", executionAttempt: 1 }, 30);
  assert.deepEqual(lastEndOf(second), lastEndOf(hold));
  // Each execution has its own hash session, abort and Wasm.
  assert.notEqual(second.ingress, first.ingress);
  assert.notEqual(second.abort, first.abort);
  assert.notEqual(second.wasm, first.wasm);
});

test("a node's alarm is due as the lease of what holds it ends, else its resident session, else never", () => {
  const resident = { expiresAt: 7 };
  const held = claimNode({ kind: "unclaimed" }, 1, { jobId: "j", executionAttempt: 1 }, 10);
  const { hold: released } = releaseNode(held, 1, "resident graph load finished", 20);
  assert.equal(alarmDue({ kind: "unclaimed" }, null), null);
  assert.equal(alarmDue(held, null), held.execution.expiresAt);
  assert.equal(alarmDue(held, resident), held.execution.expiresAt, "a session's time does not end the task that asks it");
  assert.equal(alarmDue(released, resident), 7);
  assert.equal(alarmDue(released, null), null);
});

test("a node instance from another deploy resets itself; unset ids never do", () => {
  // Ids without a time prefix keep the old rule: any mismatch resets the node.
  assert.deepEqual(checkDeploy("d1", "d2"), { kind: "node-stale", message: "stale node instance: deploy d1, coordinator is on d2" });
  assert.deepEqual(checkDeploy("d2", "d2"), { kind: "current" });
  assert.deepEqual(checkDeploy(undefined, "d2"), { kind: "current" });
  assert.deepEqual(checkDeploy("d1", undefined), { kind: "current" });
  // Deploy-time ids: only the older side is stale.
  const older = `${(1_000).toString(36)}-aaaa`;
  const newer = `${(2_000).toString(36)}-bbbb`;
  assert.equal(checkDeploy(older, newer).kind, "node-stale");
  assert.deepEqual(checkDeploy(newer, older), {
    kind: "coordinator-stale",
    message: `stale coordinator: deploy ${older}, node is on ${newer}`,
  });
});

test("work for an aborted or older attempt is refused at once", () => {
  const params = { jobId: "j", executionAttempt: 1 };
  assert.equal(attemptSuperseded(null, null, params), false);
  // A newer attempt of the same job holds the node.
  assert.equal(attemptSuperseded(null, { jobId: "j", executionAttempt: 2 }, params), true);
  assert.equal(attemptSuperseded(null, { jobId: "other", executionAttempt: 5 }, params), false);
  // The abort arrived before the work.
  assert.equal(attemptSuperseded(params, null, params), true);
  assert.equal(attemptSuperseded({ jobId: "j", executionAttempt: 2 }, null, params), true);
  assert.equal(attemptSuperseded(params, null, { jobId: "j", executionAttempt: 2 }), false);
  assert.equal(attemptSuperseded({ jobId: "other", executionAttempt: 5 }, null, params), false);
});
