/**
 * Abort + purge the Durable Objects of the listed wcol jobs, or of every job with files in R2.
 *
 *   WCOL_SHUTDOWN_SECRET=… npx tsx scripts/cf-shutdown-dos.ts k-abc…
 *   CF_ACCOUNT_ID=… WCOL_SHUTDOWN_SECRET=… npx tsx scripts/cf-shutdown-dos.ts --all
 */

import { JOB_ID, jobIdsUnder } from "../cloudflare/src/job-id.ts";
import { listR2Objects } from "./r2-cloudflare-api.ts";

const BASE = process.env.WCOL_BASE_URL;
if (!BASE) throw new Error("set WCOL_BASE_URL (for example https://wcol-coordinator.<your-subdomain>.workers.dev)");
const SECRET = process.env.WCOL_SHUTDOWN_SECRET;
const BATCH = Number(process.env.WCOL_SHUTDOWN_BATCH ?? 4);
if (!SECRET) {
  console.error("WCOL_SHUTDOWN_SECRET is required");
  process.exit(1);
}

/** The jobs `args` name. Every job is asked for by name: a mistyped id must not mean all of them. */
async function jobsNamedBy(args: readonly string[]): Promise<string[]> {
  if (args.length === 1 && args[0] === "--all") return discoverJobIds();
  if (args.length === 0) throw new Error("name the jobs to purge, or pass --all for every job");
  const unknown = args.filter((arg) => arg.startsWith("--") || !JOB_ID.test(arg));
  if (unknown.length > 0) throw new Error(`not job ids: ${unknown.map((arg) => JSON.stringify(arg)).join(", ")}; nothing was purged`);
  return [...args];
}

async function discoverJobIds(): Promise<string[]> {
  const objects = await listR2Objects("wcol-hits-exports", "_jobs/", { limit: 1000 });
  return jobIdsUnder(objects.map((object) => object.key));
}

async function shutdownBatch(jobIds: string[]): Promise<unknown> {
  const response = await fetch(`${BASE}/admin/shutdown`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-wcol-shutdown": SECRET!,
    },
    body: JSON.stringify({
      jobIds,
      attempts: [1, 2, 3],
      timeoutMs: 8_000,
    }),
  });
  const text = await response.text();
  let body: unknown = text;
  try {
    body = JSON.parse(text);
  } catch {
    // keep text
  }
  if (!response.ok) {
    throw new Error(`shutdown failed ${response.status}: ${text.slice(0, 500)}`);
  }
  return body;
}

const jobIds = await jobsNamedBy(process.argv.slice(2));
console.log(JSON.stringify({ event: "discovered", jobCount: jobIds.length, jobIds }, null, 2));

const summary = { batches: 0, aborted: 0, purged: 0, timedOut: 0, errors: 0, targets: 0 };
for (let i = 0; i < jobIds.length; i += BATCH) {
  const batch = jobIds.slice(i, i + BATCH);
  const body = (await shutdownBatch(batch)) as {
    aborted?: number;
    purged?: number;
    timedOut?: number;
    errors?: number;
    targets?: number;
    results?: unknown[];
  };
  summary.batches += 1;
  summary.aborted += body.aborted ?? 0;
  summary.purged += body.purged ?? 0;
  summary.timedOut += body.timedOut ?? 0;
  summary.errors += body.errors ?? 0;
  summary.targets += body.targets ?? 0;
  console.log(
    JSON.stringify({
      event: "batch",
      batch,
      aborted: body.aborted,
      purged: body.purged,
      timedOut: body.timedOut,
      errors: body.errors,
      targets: body.targets,
      sample: (body.results ?? []).slice(0, 8),
    }),
  );
}

console.log(JSON.stringify({ event: "done", ...summary }, null, 2));
