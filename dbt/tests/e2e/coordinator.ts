/**
 * A local WCOL for the dbt end-to-end test: the coordinator and its nodes in this process
 * (`tests/helpers/in-process-cluster.ts`), behind HTTP. `/jobs` goes to the job's coordinator,
 * with a bearer check as the Worker's front makes it; `/test-bucket` is the bucket, read and
 * written as the adapter does through R2's S3 API; `/catalog` is an Iceberg REST catalog of
 * one table, `db.events` (`tests/fixtures/iceberg`). The front, the S3 API and the catalog are
 * stand-ins: signatures are not checked.
 *
 * Prints its port, and serves until stdin closes.
 */
import fs from "node:fs";
import http, { type IncomingHttpHeaders } from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { inProcessCluster, installWorkerWasm, jobBucket, parquetOf } from "../../../tests/helpers/in-process-cluster.ts";

const BUCKET = "test-bucket";
const TOKEN = "local-test-token";
const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), "../../../tests/fixtures/iceberg");
const { names } = JSON.parse(fs.readFileSync(path.join(fixtures, "expected.json"), "utf8")) as { names: Record<string, string> };

const RAW = {
  orders:
    "SELECT i::INTEGER AS id, (i % 50)::INTEGER AS customer_id, (i % 97)::INTEGER AS amount, ['new','paid','shipped'][i % 3 + 1] AS status, DATE '2026-01-01' + (i % 30)::INTEGER AS day FROM range(5000) r(i)",
  customers: "SELECT i::INTEGER AS id, 'name' || i AS name FROM range(50) r(i)",
};

installWorkerWasm();
const bucket = jobBucket(new Uint8Array());
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-dbt-"));
for (const [table, select] of Object.entries(RAW)) bucket.objects.set(`raw/${table}.parquet`, await parquetOf(select, dir));
fs.rmSync(dir, { recursive: true, force: true });

// The Iceberg table's files, in a bucket of its own, under the keys its metadata gives them.
const lake = jobBucket(new Uint8Array());
for (const [location, name] of Object.entries(names)) {
  lake.objects.set(location.replace("s3://warehouse/", ""), new Uint8Array(fs.readFileSync(path.join(fixtures, name))));
}
let cluster: ReturnType<typeof inProcessCluster>;

type Answer = { status: number; body: string | Uint8Array; type?: string };
const json = (status: number, body: unknown): Answer => ({ status, body: JSON.stringify(body), type: "application/json" });
const xml = (text: string) => text.replace(/&/g, "&amp;").replace(/</g, "&lt;");

async function jobs(method: string, url: URL, authorization: string | undefined, body: string): Promise<Answer> {
  if (authorization !== `Bearer ${TOKEN}`) return json(401, { error: "unauthorized" });
  if (method === "POST") {
    const answer = await cluster.submit(JSON.parse(body));
    return json(answer.status, answer.body);
  }
  const answer = await cluster.status(url.pathname.slice("/jobs/".length));
  return json(answer.error === "unknown job" ? 404 : 200, answer);
}

function objects(method: string, url: URL, headers: IncomingHttpHeaders, body: Buffer): Answer {
  const key = decodeURIComponent(url.pathname.slice(`/${BUCKET}/`.length));
  if (url.searchParams.get("list-type") === "2") {
    const prefix = url.searchParams.get("prefix") ?? "";
    const found = [...bucket.objects.keys()].filter((name) => name.startsWith(prefix)).sort();
    const contents = found.map((name) => `<Contents><Key>${xml(name)}</Key></Contents>`).join("");
    return {
      status: 200,
      type: "application/xml",
      body: `<ListBucketResult><KeyCount>${found.length}</KeyCount><IsTruncated>false</IsTruncated>${contents}</ListBucketResult>`,
    };
  }
  switch (method) {
    case "PUT": {
      const copied = headers["x-amz-copy-source"];
      if (typeof copied === "string") {
        const found = bucket.objects.get(decodeURIComponent(copied).slice(`${BUCKET}/`.length));
        if (!found) return { status: 404, type: "application/xml", body: "<Error><Code>NoSuchKey</Code></Error>" };
        bucket.objects.set(key, found);
        return { status: 200, type: "application/xml", body: '<CopyObjectResult><ETag>"copied"</ETag></CopyObjectResult>' };
      }
      bucket.objects.set(key, new Uint8Array(body));
      return { status: 200, body: "" };
    }
    case "DELETE":
      bucket.objects.delete(key);
      return { status: 204, body: "" };
    default: {
      const found = bucket.objects.get(key);
      if (!found) return { status: 404, type: "application/xml", body: "<Error><Code>NoSuchKey</Code></Error>" };
      return { status: 200, body: found };
    }
  }
}

function catalog(url: URL): Answer {
  if (url.pathname === "/catalog/v1/config") return json(200, { defaults: {}, overrides: {} });
  if (url.pathname !== "/catalog/v1/namespaces/db/tables/events") return json(404, {});
  return json(200, { "metadata-location": Object.keys(names).find((location) => names[location] === "metadata.json") });
}

const server = http.createServer(async (request, response) => {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  const body = Buffer.concat(chunks);
  const url = new URL(request.url ?? "/", "http://local");
  let answer: Answer;
  try {
    answer = url.pathname.startsWith("/jobs")
      ? await jobs(request.method ?? "GET", url, request.headers.authorization, body.toString())
      : url.pathname.startsWith("/catalog")
        ? catalog(url)
        : objects(request.method ?? "GET", url, request.headers, body);
  } catch (error) {
    answer = json(500, { error: String(error) });
  }
  response.writeHead(answer.status, {
    "content-length": Buffer.byteLength(answer.body),
    ...(answer.type ? { "content-type": answer.type } : {}),
  }).end(request.method === "HEAD" ? undefined : answer.body);
});

server.listen(0, "127.0.0.1", () => {
  const { port } = server.address() as { port: number };
  const catalogs = { main: { uri: `http://127.0.0.1:${port}/catalog`, warehouse: "w", buckets: { warehouse: "lake" } } };
  const env = {
    WCOL_JOB_SYNC_MS: process.env.WCOL_JOB_SYNC_MS ?? "10000",
    WCOL_ICEBERG_CATALOGS: JSON.stringify(catalogs),
    WCOL_ICEBERG_TOKEN_MAIN: TOKEN,
    R2_LAKE: lake,
  };
  cluster = inProcessCluster(bucket, { env: env as unknown as Record<string, string> });
  console.log(port);
});
process.stdin.on("end", () => process.exit(0)).resume();
