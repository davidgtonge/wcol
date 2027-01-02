/**
 * The examples in the Docs pages (docs/*.md). A `sql`, `sh` or `js` block with a table, or a `json`
 * or `text` block, right under it is an example, and what is under it is what it printed:
 *
 * - `sql` runs on the sample, with the native command.
 * - `sh` and `js` run in a folder of their own, beside the sample. `WCOL_URL` leads to both Workers on a local
 *   Miniflare, and what they ask of R2 with `wrangler --remote` goes to its bucket.
 *
 * tests/docs-examples.test.ts holds the pages to this. After a change, write the answers anew:
 *
 *   (cd rust && cargo build -p wcol --bin wcol) && npm run build && npx tsx scripts/docs-examples.ts
 */

import { execFile } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ROOT } from "./harness.ts";
import { localWorkers } from "./local-workers.ts";

export const DOCS = path.join(ROOT, "docs");
const COMMAND = path.join(ROOT, "rust/target/debug/wcol");
const DATA = path.join(ROOT, "data");
const SAMPLE = "hits_subset_500k.parquet";

export type Language = "sql" | "sh" | "js";
type Output = { readonly ok: boolean; readonly text: string };

const CODE = String.raw`(?:(?!\`\`\`)[^])*`;
const EXAMPLE = new RegExp(String.raw`(?<asked>^\`\`\`(?<language>sql|sh|js)\n(?<code>${CODE})^\`\`\`\n\n)(?:^\`\`\`(?<format>json|text)\n${CODE}^\`\`\`\n|(?:^\|.*\n)+)`, "gm");

/** `markdown` with each example's answer as `run` gives it. The examples run in their order. */
export async function answered(markdown: string, run: (language: Language, code: string, format: string) => Promise<string>): Promise<string> {
  let answered = "";
  let end = 0;
  for (const match of markdown.matchAll(EXAMPLE)) {
    const { asked, language, code, format } = match.groups!;
    answered += markdown.slice(end, match.index) + asked + (await run(language as Language, code!, format ?? "text"));
    end = match.index + match[0].length;
  }
  return answered + markdown.slice(end);
}

const block = (text: string, format: string) => `\`\`\`${format}\n${text.trimEnd()}\n\`\`\`\n`;

/** A JSON answer as a Markdown table, its columns of numbers to the right. */
export function table(json: string): string {
  const { columns, rows } = JSON.parse(json) as { columns: string[]; rows: unknown[][] };
  const cell = (value: unknown) => String(value ?? "NULL").replace(/[\\|*<`[]/g, "\\$&");
  const line = (cells: readonly string[]) => `| ${cells.join(" | ")} |\n`;
  const isNumbers = (at: number) => rows.every((row) => row[at] === null || Number.isFinite(Number(row[at])));
  return line(columns.map(cell)) + line(columns.map((_, at) => (isNumbers(at) ? "---:" : "---"))) + rows.map((row) => line(row.map(cell))).join("");
}

const outputOf = (command: string, args: readonly string[], cwd: string, env: NodeJS.ProcessEnv): Promise<Output> =>
  new Promise((resolve) => {
    execFile(command, args, { cwd, env, timeout: 60_000 }, (error, stdout, stderr) => resolve(error ? { ok: false, text: stderr } : { ok: true, text: stdout }));
  });

/** What the wrangler file sets for the coordinator. */
function shippedSettings(): Record<string, string> {
  const [, vars = ""] = fs.readFileSync(path.join(ROOT, "cloudflare/wrangler.toml"), "utf8").split("\n[vars]\n");
  return Object.fromEntries([...vars.matchAll(/^(\w+) = "(.*)"$/gm)].map(([, name, value]) => [name!, value!]));
}

export type Host = {
  readonly query: (sql: string) => Promise<Output>;
  readonly run: (language: Language, code: string, format: string) => Promise<string>;
  readonly close: () => Promise<void>;
};

/** What is not built yet that the examples need, or undefined. */
export const missing = (): string | undefined => (fs.existsSync(COMMAND) ? undefined : "build the command first: cd rust && cargo build -p wcol --bin wcol");

/** The native command, and both Workers with the sample in their bucket. */
export async function openHost(): Promise<Host> {
  // In the checkout, where `npx` finds its wrangler.
  const stored = fs.mkdtempSync(path.join(DATA, "docs-"));
  fs.symlinkSync(path.join(DATA, SAMPLE), path.join(stored, SAMPLE));
  const secrets = { WCOL_API_TOKEN: "local", WCOL_SHUTDOWN_SECRET: "local" };
  const workers = localWorkers(
    { ...shippedSettings(), ...secrets },
    {
      // Where `wrangler --persist-to` looks.
      resourcePersistencePath: path.join(stored, "v3"),
      handleStructuredLogs: () => {},
    },
  );
  const url = await workers.ready;
  await (await workers.getR2Bucket("OUTPUT")).put("hits.parquet", fs.readFileSync(path.join(DATA, SAMPLE)));
  const env = { ...process.env, ...secrets, WCOL_URL: url.origin, PATH: `${path.dirname(COMMAND)}:${process.env.PATH}` };
  const query = (sql: string) => outputOf(COMMAND, [SAMPLE, sql], stored, env);
  /** Until the job that `answer` says was accepted has ended: the next example's would run apart beside it, with another id. */
  const ended = async (answer: string): Promise<void> => {
    const [, jobId] = /"jobId":"(\w+)".*"state":"accepted"/.exec(answer) ?? [];
    const open = async () => {
      const response = await fetch(`${url.origin}/jobs/${jobId}`, { headers: { authorization: `Bearer ${secrets.WCOL_API_TOKEN}` } });
      const { state } = (await response.json()) as { state?: string };
      return state === "accepted" || state === "running";
    };
    while (jobId && (await open())) await new Promise((resolve) => setTimeout(resolve, 50));
  };
  return {
    query,
    run: async (language, code, format) => {
      if (language === "sql") {
        const { ok, text } = await query(code);
        return ok ? table(text) : block(text, "text");
      }
      const { text } =
        language === "js"
          ? await outputOf("node", ["--input-type=module", "-e", code], stored, env)
          : await outputOf("bash", ["-o", "pipefail", "-c", code.replaceAll("--remote", `--persist-to ${stored}`)], stored, env);
      await ended(text);
      return block(text, format);
    },
    close: async () => {
      await workers.dispose();
      fs.rmSync(stored, { recursive: true });
    },
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const host = await openHost();
  for (const name of fs.readdirSync(DOCS).filter((file) => file.endsWith(".md"))) {
    const file = path.join(DOCS, name);
    const markdown = fs.readFileSync(file, "utf8");
    fs.writeFileSync(file, await answered(markdown, host.run));
  }
  await host.close();
}
