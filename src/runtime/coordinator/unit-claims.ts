/**
 * Run-time scan balancing. The planner gives every scan of a split object a queue of units
 * (row groups whose fetches stand alone) and a catalog of all of them, dealing units to the
 * queues by cost, most expensive first. A scan asks for its next unit and gets the front of
 * the fullest queue in its group (its own on a tie): about the heaviest work left, whoever
 * it was dealt to. Heavy units start early on whichever scan has room, and the last units
 * handed out are the lightest, so a slow scan finishes on light work instead of the heavy
 * front of its own queue. A row top-k's queues are ordered best first instead (`best_units_first`
 * in `wcol-plan`), so its bound tightens early. The queues live on the job's coordinator, per
 * attempt: a new attempt starts from the plan again.
 */

import type { TaskWork } from "../execution-graph.ts";
import { WcolError } from "../error-class.ts";

/** Remaining units per task, per work group, per `jobId#aN` attempt. */
export type WorkQueues = Map<string, Map<number, Map<number, number[]>>>;

export function attemptKey(jobId: string, attempt: number): string {
  return `${jobId}#a${attempt}`;
}

/** Queue each task's own units for `attempt`. Tasks without work are not scans that balance. */
export function registerWork(
  queues: WorkQueues,
  attempt: string,
  tasks: readonly { readonly id: number; readonly work?: TaskWork }[],
): void {
  const groups = new Map<number, Map<number, number[]>>();
  for (const task of tasks) {
    if (!task.work) continue;
    let group = groups.get(task.work.group);
    if (!group) {
      group = new Map();
      groups.set(task.work.group, group);
    }
    group.set(task.id, [...task.work.ownUnits]);
  }
  queues.set(attempt, groups);
}

export function forgetWork(queues: WorkQueues, attempt: string): void {
  queues.delete(attempt);
}

/** The next unit for `taskId`: the front of its group's fullest queue, its own on a tie. */
export function nextUnit(queues: WorkQueues, attempt: string, taskId: number): number | null {
  const group = [...(queues.get(attempt)?.values() ?? [])].find((tasks) => tasks.has(taskId));
  let fullest = group?.get(taskId);
  // A fence: the queues live in this coordinator's memory, an attempt at a time, and one that
  // was forgotten, or lost with the isolate, is another attempt's to make again.
  if (!group || !fullest) throw new WcolError("retryable", `task ${taskId} has no work queue in ${attempt}`);
  for (const queue of group.values()) {
    if (queue.length > fullest.length) fullest = queue;
  }
  return fullest.shift() ?? null;
}

/** Work queues for one run (local runners and tests). */
export function localWork(tasks: readonly { readonly id: number; readonly work?: TaskWork }[]): (taskId: number) => number | null {
  const queues: WorkQueues = new Map();
  registerWork(queues, "local", tasks);
  return (taskId) => nextUnit(queues, "local", taskId);
}
