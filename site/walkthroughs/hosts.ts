/** "What a task asks of its host": a recorded run, request by request. */

import { number, type Part, sql, steps, sum, table } from "./parts.ts";
import type { Act, Event, Trace } from "./record.ts";

/** What each kind of host does about a request. */
type Answers = { readonly native: string; readonly browser: string; readonly cloudflare: string };
type Step = { readonly title: string; readonly shows: (event: Event) => boolean; readonly text: string; readonly answers: Answers };

/** Every event of the run in order, on a line for each task. An event has the number of the step that explains it. */
function timeline({ tasks, events }: Trace, stepOf: (event: Event) => number | undefined): string {
  const [width, left, lane] = [400, 62, 26];
  const x = (at: number) => (left + ((at + 0.5) * (width - left)) / events.length).toFixed(1);
  const y = (task: number) => task * lane;
  const ticks = events.map((event, at) => `<path data-at="${stepOf(event) ?? ""}" d="M${x(at)} ${y(event.task) + 4}v${lane - 8}"/>`);
  const names = tasks.map((name, task) => `<text x="0" y="${y(task) + lane / 2 + 4}">${name}</text>`);
  return `<figure>
<svg class="timeline" viewBox="0 0 ${width} ${tasks.length * lane}" role="img" aria-label="The ${events.length} requests of the run in order, on a line for each task. Those of this step stand out.">${names.join("")}${ticks.join("")}</svg>
<figcaption>All ${events.length} requests of the run, in order from left to right. Those of this step stand out.</figcaption>
</figure>`;
}

const bytesOf = (act: Act) => ("bytes" in act ? act.bytes : 0);

/** How often each task made these requests, and for how many bytes. */
function tally(tasks: readonly string[], events: readonly Event[]): string {
  const bytes = events.some(({ act }) => bytesOf(act) > 0);
  const rows = tasks.flatMap((name, task) => {
    const acts = events.filter((event) => event.task === task).map(({ act }) => act);
    return acts.length === 0 ? [] : [[name, number(acts.length), ...(bytes ? [number(sum(acts.map(bytesOf)))] : [])]];
  });
  return table(["Task", "Requests", ...(bytes ? ["Bytes"] : [])], rows);
}

export function hostsPage(trace: Trace): string {
  const { tasks, events } = trace;
  const isScan = (event: Event) => tasks[event.task]!.startsWith("Scan");
  const kind = (...kinds: readonly Act["kind"][]) => (event: Event) => kinds.includes(event.act.kind);

  const list: readonly Step[] = [
    {
      title: "More work",
      shows: kind("claim"),
      text: "Each scan is dealt some row groups at the start. It asks for each one in turn, and gets it from whichever scan has the most left, so a fast scan takes over work from a slow one. The last request of each scan finds nothing left.",
      answers: { native: "a list in memory, shared by the threads.", browser: "one worker keeps the list, and the scans in the other workers ask it.", cloudflare: "the coordinator keeps the list, and the scans call it." },
    },
    {
      title: "Bytes of the file",
      shows: kind("read"),
      text: "For each row group, a scan asks for the bytes of the columns it needs. It asks for the next ones while it still decodes the last.",
      answers: { native: "a separate thread reads the file, so the scan's thread can go on.", browser: "a slice of your file, or an HTTP range request.", cloudflare: "a ranged read from R2 storage. It takes longer, so a scan has more of them going at once." },
    },
    {
      title: "Send a buffer",
      shows: (event) => isScan(event) && kind("send")(event),
      text: "A scan fills a buffer for each reducer, here of about 64 KiB. When one is full, or the scan is done, it goes to the reducer.",
      answers: { native: "the other task gets the buffer itself, so nothing is copied.", browser: "it is copied to the other task, which may be in another worker.", cloudflare: "it is streamed to another Durable Object." },
    },
    {
      title: "Wait for room",
      shows: kind("wait"),
      text: "Until a full buffer is taken, the scan has nowhere to put more. It stops, and goes on when there is room. That is how a slow reducer slows down the scans, instead of data piling up in memory.",
      answers: { native: "the thread runs another task meanwhile.", browser: "the worker runs another task meanwhile.", cloudflare: "the stream takes no more until the other side has read some." },
    },
    {
      title: "More memory",
      shows: kind("grow"),
      text: "A task starts small, and asks before it takes more memory. Here the reducers' tables of groups grew.",
      answers: { native: "granted from the query's memory budget, or refused if there is too little left.", browser: "granted, but the query is stopped if it passes its budget.", cloudflare: "granted, as the plan already limits a reducer's table." },
    },
    {
      title: "Write to disk",
      shows: kind("spill"),
      text: "A reducer whose table can grow no more writes its groups out, and starts again with an empty table. This is called spilling. The groups are split into 16 parts by their hash. When the input ends, the reducer writes out what is left as well.",
      answers: { native: "a temporary file, gone when the task ends.", browser: "a file in the browser’s private storage, deleted when the query ends.", cloudflare: "objects in R2 storage, deleted when the task ends." },
    },
    {
      title: "Read it back",
      shows: kind("read back"),
      text: "Now a reducer takes one part at a time, and merges what each spill wrote of it. All of a group is in the same part, so when a part is done, so are its groups. Only one part has to fit in memory, and one that does not is split again.",
      answers: { native: "read from the temporary file.", browser: "read from that file.", cloudflare: "read from R2 storage." },
    },
    {
      title: "Send the result",
      shows: (event) => !isScan(event) && kind("send")(event),
      text: "When a reducer has merged a part, it sends on the five largest groups in it. The finaliser keeps the five largest of all, and writes the answer.",
      answers: { native: "printed as JSON.", browser: "shown on the page.", cloudflare: "returned by the job API." },
    },
  ];
  const parts: readonly Part[] = list.map(({ title, shows, text, answers }) => ({
    title,
    body: `<p>${text}</p>
${tally(tasks, events.filter(shows))}
<dl class="answers"><dt>Your machine</dt><dd>${answers.native}</dd><dt>Browser</dt><dd>${answers.browser}</dd><dt>Cloudflare</dt><dd>${answers.cloudflare}</dd></dl>`,
  }));
  const stepOf = (event: Event) => {
    const at = list.findIndex(({ shows }) => shows(event));
    return at < 0 ? undefined : at + 1;
  };

  return `<p>A task never opens a file or a connection itself. When it needs something, it asks the program that runs it, its host. The tasks are the same on your machine, in the browser and on Cloudflare. Only the hosts differ.</p>
<p>This is a recorded run of one query, with two scans and two reducers. We gave each reducer only ${number(trace.groupBytes / 1024)} KiB for its groups, so that they would not fit.</p>
${sql(trace.sql)}
${steps(timeline(trace, stepOf), parts)}`;
}
