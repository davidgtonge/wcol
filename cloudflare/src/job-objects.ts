/**
 * Which coordinator a job's requests go to. The shared coordinator is asked first and decides:
 * it runs one job at a time, and sends one that comes meanwhile to objects of its own.
 */
import { coordinatorName, isSharedJob, sharedJobId } from "./job-id.ts";
import { doLocation } from "./node/session.ts";

/** The shared coordinator's answer to a job it does not run, which then runs apart (421 Misdirected Request). */
export const RUN_APART = 421;

type JobObjectsEnv = { readonly WCOL_COORDINATOR: DurableObjectNamespace; readonly WCOL_DO_LOCATION_HINT?: string };
type Coordinator = { fetch(request: Request): Promise<Response> };

function coordinatorOf(env: JobObjectsEnv, jobId: string): Coordinator {
  const coordinators = env.WCOL_COORDINATOR;
  // A new coordinator is created here: near the bucket, with its scans.
  return coordinators.get(coordinators.idFromName(coordinatorName(jobId)), doLocation(env)) as Coordinator;
}

/** Submit `payload` as the client's job `id`: on the shared objects if they are free, else on its own. */
export async function submitJob(env: JobObjectsEnv, id: string, payload: Readonly<Record<string, unknown>>): Promise<Response> {
  const submit = (jobId: string) =>
    coordinatorOf(env, jobId).fetch(
      new Request("http://do/jobs", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ...payload, jobId }),
      }),
    );
  const shared = await submit(sharedJobId(id));
  return shared.status === RUN_APART ? submit(id) : shared;
}

/** `GET path` of a job, by the id it was answered with or the one its client gave it. */
export async function askJob(env: JobObjectsEnv, id: string, path: "/jobs" | "/jobs/live"): Promise<Response> {
  const ask = (jobId: string) => coordinatorOf(env, jobId).fetch(new Request(`http://do${path}?jobId=${encodeURIComponent(jobId)}`));
  if (isSharedJob(id)) return ask(id);
  const shared = await ask(sharedJobId(id));
  if (shared.status !== 404) return shared;
  await shared.body?.cancel();
  return ask(id);
}
