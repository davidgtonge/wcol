/** The walkthroughs, in reading order. */

import { groupByPage } from "./group-by.ts";
import { hostsPage } from "./hosts.ts";
import { parquetPage } from "./parquet.ts";
import { planPage } from "./plan.ts";
import type { Recorded } from "./record.ts";
import { snappyPage } from "./snappy.ts";
import { THREAD_RUN } from "./threads-run.ts";
import { threadsPage } from "./threads.ts";

type Walkthrough = { readonly route: string; readonly title: string; readonly about: string; readonly body: (recorded: Recorded) => string };

const WALKTHROUGHS: readonly Walkthrough[] = [
  { route: "/how-it-works/plan/", title: "From SQL to tasks", about: "pick a query, and see the tasks WCOL plans for it.", body: planPage },
  { route: "/how-it-works/parquet/", title: "Inside a Parquet file", about: "read a small one byte by byte.", body: ({ small }) => parquetPage(small) },
  { route: "/how-it-works/group-by/", title: "Following a GROUP BY", about: "watch counts go from the scans to the answer.", body: ({ groupBy }) => groupByPage(groupBy) },
  { route: "/how-it-works/hosts/", title: "What a task asks of its host", about: "step through a run that has too little memory.", body: ({ trace }) => hostsPage(trace) },
  { route: "/how-it-works/threads/", title: "How threads share the tasks", about: "follow a run on four threads, turn by turn.", body: () => threadsPage(THREAD_RUN) },
  { route: "/how-it-works/snappy/", title: "Snappy without unsafe", about: "how safe Rust decompresses fast, and where other libraries are faster.", body: snappyPage },
];

/** For the page above them. */
export const walkthroughList = `<ul>
${WALKTHROUGHS.map(({ route, title, about }) => `<li><a href="${route}">${title}</a>: ${about}</li>`).join("\n")}
</ul>`;

export type Page = { readonly route: string; readonly title: string; readonly body: string };

export const walkthroughs = (recorded: Recorded): readonly Page[] =>
  WALKTHROUGHS.map(({ route, title, body }, at) => {
    const next = WALKTHROUGHS[at + 1];
    return {
      route,
      title,
      body: `<link rel="stylesheet" href="/walkthroughs.css">
<script type="module" src="/walkthroughs.js"></script>
<p class="small"><a href="/how-it-works/">How it works</a></p>
<h1>${title}</h1>
${body(recorded)}
<p class="next">${next ? `Next: <a href="${next.route}">${next.title}</a>` : `Now try your own query in the <a href="/playground/">playground</a>`}</p>`,
    };
  });
