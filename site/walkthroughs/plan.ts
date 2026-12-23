/** "From SQL to tasks": the real plans of five queries. */

import { choices, listed, number, type Part, size, sql } from "./parts.ts";
import { planFigure } from "./plan-figure.ts";
import type { Recorded, TaskPlan } from "./record.ts";

type Tasks = Extract<TaskPlan, { kind: "tasks" }>;

function tasksOf(plan: TaskPlan): Tasks {
  if (plan.kind !== "tasks") throw new Error("the footer answers this query");
  return plan;
}

const plural = (count: number, one: string) => `${number(count)} ${one}${count === 1 ? "" : "s"}`;

function captionOf({ rowGroups, scans, reducers, bytes }: Tasks, fileBytes: number): string {
  const read = rowGroups.filter((group) => group.read).length;
  const from = read === rowGroups.length ? `${read} row groups` : `${read} of ${rowGroups.length} row groups`;
  const tasks = [plural(scans.length, "scan"), ...(reducers > 0 ? [plural(reducers, "reducer")] : []), "the finaliser"];
  return `${listed(tasks)}, to read ${size(bytes)} of the ${size(fileBytes)} file from ${from}.`;
}

const rowCounts = ({ rowGroups }: Tasks) => rowGroups.map(({ rows, read }) => ({ note: `${number(rows)} rows`, read }));

export function planPage({ plans, skipsBy, fileBytes, footerBytes }: Recorded): string {
  const [few, many, skip, sort] = [tasksOf(plans.few), tasksOf(plans.many), tasksOf(plans.skip), tasksOf(plans.sort)];
  if (plans.footer.kind !== "footer") throw new Error("the footer should answer COUNT(*)");
  const drawn = (plan: Tasks, rowGroups = rowCounts(plan)) => planFigure({ ...plan, rowGroups }, captionOf(plan, fileBytes));
  const ranges = skipsBy.map(([least, greatest]) => (least === greatest ? `${least} only` : `${least} to ${greatest}`));
  const others = new Set(ranges.filter((_, group) => !skip.rowGroups[group]!.read));

  const parts: readonly Part[] = [
    {
      title: "Few groups",
      body: `${sql(few.sql)}
${drawn(few)}
<p>The statistics in the footer limit how many regions there can be. Their counts need at most ${size(few.groups.bytes)}, so one task can hold them all. Each scan counts its own rows, and the finaliser adds the counts together.</p>`,
    },
    {
      title: "Many groups",
      body: `${sql(many.sql)}
${drawn(many)}
<p>The footer does not say how many users there are, so the planner allows for a new one on every row. That could take ${size(many.groups.bytes)}, so it splits the groups between ${many.reducers} reducers. A hash of the user decides which reducer gets a count. All the counts of one user meet there, so each reducer can send on just its five largest.</p>`,
    },
    {
      title: "Skipping data",
      body: `${sql(skip.sql)}
${drawn(skip, skip.rowGroups.map(({ read }, group) => ({ note: ranges[group]!, read })))}
<p>The footer gives the smallest and largest <code>CounterID</code> of each row group, shown in the boxes. Only the first can hold a 17: the others hold ${listed([...others])}. The planner skips those, and one scan is enough for what is left.</p>`,
    },
    {
      title: "Sorting",
      body: `${sql(sort.sql)}
${drawn(sort)}
<p>There is nothing to group. Each scan keeps the ten earliest rows it has seen, and sends only those. The finaliser picks the ten earliest of them.</p>`,
    },
    {
      title: "No tasks",
      body: `${sql(plans.footer.sql)}
<p>The footer holds the number of rows in each row group. They add up to ${number(plans.footer.rows)}, which is the answer, so there is nothing to run.</p>`,
    },
  ];

  return `<p>Before it reads any data, WCOL plans which tasks to run. It needs only the query and the file's footer: the last ${size(footerBytes)} of this ${size(fileBytes)} sample, with the schema and statistics for each row group.</p>
<p>Pick a query to see its plan. These are the real plans for up to four scans, made by WCOL's planner when this page was built.</p>
${choices("Query", parts)}
<h2>How many tasks</h2>
<ul>
<li><strong>Scans:</strong> on your machine there is one for each thread, but no more than there are row groups. The lines show who starts with which row groups. A scan that runs out takes over one from the scan with the most left.</li>
<li><strong>Reducers:</strong> enough that each has a reasonable share of the groups and of the rows. If a query has more groups than fit in memory, its reducers <a href="/how-it-works/hosts/">write some to disk</a>.</li>
</ul>`;
}
