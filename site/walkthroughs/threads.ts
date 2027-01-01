/** "How threads share the tasks": a recorded run on four threads, turn by turn. */

import { number, type Part, sql, steps, sum, table } from "./parts.ts";

/** Why a thread put a task down: it waits for the file, for input or for room in its buffers, or it is done. */
export type Stop = "file" | "input" | "room" | "done";
/** What a thread did on one task until the task could go no further. */
export type Turn = { readonly thread: number; readonly task: string; readonly from: number; readonly to: number; readonly stop: Stop };
export type ThreadRun = {
  readonly sql: string;
  /** The query's memory budget, in bytes. */
  readonly memory: number;
  /** In the order they began. */
  readonly turns: readonly Turn[];
  /** Reads of the file, by other threads. */
  readonly reads: readonly { readonly task: string; readonly from: number; readonly to: number }[];
};

type Span = { readonly from: number; readonly to: number };
type Step = { readonly title: string; readonly shows?: (turn: Turn) => boolean; readonly body: string };

const AFTER: { readonly [stop in Stop]: string } = { file: "waits for the file", input: "waits for input", room: "waits for room", done: "is done" };
const length = ({ from, to }: Span) => to - from;
const millis = (micros: number) => (micros / 1000).toFixed(2);
const kindOf = (task: string) => task.split(" ")[0]!.toLowerCase();
const unique = <T>(values: readonly T[]) => [...new Set(values)];

/** When each thread had no task to run, between its first turn and the end. */
function idleOf(turns: readonly Turn[], end: number): readonly (Span & { readonly thread: number })[] {
  return turns.map((turn) => {
    const next = turns.find(({ thread, from }) => thread === turn.thread && from >= turn.to);
    return { thread: turn.thread, from: turn.to, to: next?.from ?? end };
  });
}

const WIDTH = 400;
const LEFT = 54;
const LANE = 26;

/** The turns on a line for each thread, and the reads of the file below them. A turn has the numbers of the steps that explain it. */
function timeline({ turns, reads }: ThreadRun, stepsOf: (turn: Turn) => string, atReads: number, atIdle: number): string {
  const end = Math.max(...turns.map(({ to }) => to));
  const threads = Math.max(...turns.map(({ thread }) => thread));
  const scale = (WIDTH - LEFT) / end;
  const bar = (kind: string, span: Span, lane: number) =>
    `<rect class="${kind}" x="${(LEFT + span.from * scale).toFixed(1)}" y="${lane * LANE + 3}" width="${Math.max(1, length(span) * scale - 0.5).toFixed(1)}" height="${LANE - 6}"/>`;
  const label = ({ task, thread, ...span }: Turn) => {
    const width = length(span) * scale;
    const text = width > 36 ? task : width > 8 ? task.split(" ")[1] : undefined;
    return text ? `<text class="on" x="${(LEFT + ((span.from + span.to) / 2) * scale).toFixed(1)}" y="${(thread - 1) * LANE + 16.5}">${text}</text>` : "";
  };
  const names = Array.from({ length: threads }, (_, lane) => `<text x="0" y="${lane * LANE + 17}">Thread ${lane + 1}</text>`);
  const drawn = [
    ...names,
    `<text x="0" y="${threads * LANE + 17}">File</text>`,
    ...idleOf(turns, end).filter((idle) => length(idle) * scale > 2).map((idle) => `<g data-at="${atIdle}">${bar("idle", idle, idle.thread - 1)}</g>`),
    ...turns.map((turn) => `<g data-at="${stepsOf(turn)}"><title>${turn.task}, ${millis(length(turn))} ms, then it ${AFTER[turn.stop]}</title>${bar(kindOf(turn.task), turn, turn.thread - 1)}${label(turn)}</g>`),
    ...reads.map((read) => `<g data-at="${atReads}"><title>Read for ${read.task}</title>${bar("read", read, threads)}</g>`),
  ];
  return `<figure>
<svg class="turns" viewBox="0 0 ${WIDTH} ${(threads + 1) * LANE}" role="img" aria-label="The ${turns.length} turns of the run from left to right, on a line for each thread. Those of this step stand out.">${drawn.join("\n")}</svg>
<figcaption><span class="key scan"></span>Scan <span class="key reducer"></span>Reducer <span class="key finaliser"></span>Finaliser. Each box is a turn, with its task’s number. Those of this step stand out.</figcaption>
</figure>`;
}

const turnTable = (turns: readonly Turn[]) =>
  table(["Thread", "Task", "Milliseconds", "Then it"], turns.map((turn) => [turn.thread, turn.task, millis(length(turn)), AFTER[turn.stop]]));

export function threadsPage(run: ThreadRun): string {
  const { turns } = run;
  const end = Math.max(...turns.map(({ to }) => to));
  const threads = unique(turns.map(({ thread }) => thread)).sort((a, b) => a - b);
  const tasks = unique(turns.map(({ task }) => task)).sort();
  const first = threads.map((thread) => turns.find((turn) => turn.thread === thread)!);
  const stopped = (stop: Stop) => turns.filter((turn) => turn.stop === stop);
  const [full] = stopped("room") as [Turn];
  const moved = turns.filter(({ task }) => task === full.task);
  const without = tasks.filter((task) => kindOf(task) === "scan" && !run.reads.some((read) => read.task === task));
  const inputs = unique(stopped("input").map(({ task }) => task)).sort();

  const list: readonly Step[] = [
    {
      title: "Take a task",
      shows: (turn) => first.includes(turn),
      body: `<p>The threads share one list of the tasks that are ready to run. At the start that is all ${tasks.length}. A free thread takes the one that comes first in the plan: scans, then reducers, then the finaliser. So each thread began with a scan. A task's first turn includes setting it up, which is most of the time here.</p>
${turnTable(first)}`,
    },
    {
      title: "Wait for the file",
      shows: ({ stop }) => stop === "file",
      body: `<p>A scan asks for the bytes it needs, and can do nothing until they are there. Its thread does not wait with it. It puts the scan down, and takes another task. A separate thread reads the file, in the bottom row, and then puts the scan back on the list.</p>
${turnTable(stopped("file"))}
<p>${without.join(" and ")} is not here. The other scans had already taken every row group, so it was done at once.</p>`,
    },
    {
      title: "Wait for input",
      shows: ({ stop }) => stop === "input",
      body: `<p>A reducer works through what the scans have sent it, and stops when it needs more. The first turns are short, as no scan had sent anything yet. After that, a task is back on the list only when something has come for it: a buffer, or word that a scan is done.</p>
${table(["Task", "Turns that ended so", "Milliseconds"], inputs.map((task) => [task, stopped("input").filter((turn) => turn.task === task).length, millis(sum(stopped("input").filter((turn) => turn.task === task).map(length)))]))}`,
    },
    {
      title: "Wait for room",
      shows: (turn) => turn === full,
      body: `<p>A scan has two buffers for each reducer. ${full.task} filled them faster than the reducers emptied them, so after ${millis(length(full))} ms it had nowhere to put more, and stopped. Its thread took ${turns.find(({ thread, from }) => thread === full.thread && from >= full.to)!.task} next. That is how the threads move to where the work has piled up.</p>`,
    },
    {
      title: "Go on, on any thread",
      shows: (turn) => moved.includes(turn),
      body: `<p>A reducer that is done with a buffer gives it back, and puts the scan on the list again. Whichever thread is free takes it, as a task does not belong to a thread. ${full.task} had ${moved.length} turns, on ${unique(moved.map(({ thread }) => thread)).length} threads.</p>
${turnTable(moved)}`,
    },
    {
      title: "Nothing to do",
      body: `<p>When no task is ready, a thread sleeps until one is. The sample has only five row groups, so for a while there was less work than there were threads.</p>
${table(["Thread", "Milliseconds at work", "With nothing to do"], first.map(({ thread, from }) => {
        const worked = sum(turns.filter((turn) => turn.thread === thread).map(length));
        return [thread, millis(worked), millis(end - from - worked)];
      }))}`,
    },
    {
      title: "Finish",
      shows: ({ stop }) => stop === "done",
      body: `<p>A task that is done gives its memory back, and its thread takes another. The finaliser is last, as it needs what every reducer found. When no task is left, the query is done, here after ${millis(end)} ms.</p>`,
    },
  ];
  const numbered = (shown: (step: Step) => boolean | undefined) => list.flatMap((step, at) => (shown(step) ? [at + 1] : [])).join(" ");
  const at = (title: string) => list.findIndex((step) => step.title === title) + 1;

  return `<p>On your machine, WCOL runs the tasks of a query on threads, one for each core unless you ask for fewer. There are often more tasks than threads. So a thread works on a task until the task can go no further, and then takes another. We call that a turn.</p>
<p>This is a recorded run on ${threads.length} threads with ${number(run.memory / 1024 / 1024)} MiB of memory. Its ${tasks.length} tasks took ${turns.length} turns.</p>
${sql(run.sql)}
${steps(timeline(run, (turn) => numbered(({ shows }) => shows?.(turn)), at("Wait for the file"), at("Nothing to do")), list satisfies readonly Part[])}
<h2>What keeps it safe</h2>
<ul>
<li><strong>One lock:</strong> it guards the list. A thread holds it to take a task or to put one back, and never while a task computes.</li>
<li><strong>One owner:</strong> only the thread that runs a task can reach it, so nothing inside a task needs a lock.</li>
<li><strong>No hanging:</strong> if no task is ready or running, and no read or write of a file is on its way, nothing can ever go on. The query then fails, with an error that says what each task waits for.</li>
</ul>
<p>Read more in the <a href="https://github.com/davidgtonge/wcol/blob/main/docs/native-host.md">design of the native host</a>.</p>`;
}
