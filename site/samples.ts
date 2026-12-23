/** Which of the docs' samples a reader can run in the page, worked out from their code as the site is built. */

import type { QueryOptions } from "../src/browser/client.ts";

/** The sample file, in the bucket of the requests to Cloudflare. */
const OBJECT = { bucket: "output", key: "hits.parquet" };

export type Query = { readonly sql: string; readonly options: Pick<QueryOptions, "table" | "memoryBytes"> };

/** The command on the sample file, alone or with its answer piped to `jq`. The shell reads `$`, a backquote and a backslash in the double quotes, so a query has none. */
const COMMAND = /^wcol hits_subset_500k\.parquet\s+(?:\\\n\s*)?"(?<sql>[^"$`\\]+)"(?<options>(?:\s+(?:\\\n\s*)?--[\w-]+ \S+)*)(?:\s*\|\s*jq .*)?$/;
/** A request to Cloudflare for the answer to a query. */
const REQUEST = /^curl -s "\$WCOL_URL\/jobs" -H "Authorization: Bearer \$WCOL_API_TOKEN" -d '(?<body>\{[^']*\})'(?: \| jq .*)?$/;

/** What the command's options are for the browser. Its answers do not depend on the threads, of which it has one. Any other option needs the command. */
const OPTIONS: Readonly<Record<string, (value: string) => Query["options"]>> = {
  "--table": (value) => ({ table: value }),
  "--memory": (value) => ({ memoryBytes: Number(value) }),
  "--threads": () => ({}),
};

function commandQuery(code: string): Query | undefined {
  const { sql, options = "" } = COMMAND.exec(code)?.groups ?? {};
  const given = [...options.matchAll(/(--[\w-]+) (\S+)/g)].map(([, name, value]) => OPTIONS[name!]?.(value!));
  return sql && given.every((option) => option !== undefined) ? { sql, options: Object.assign({}, ...given) } : undefined;
}

function requestQuery(code: string): Query | undefined {
  const body = REQUEST.exec(code)?.groups?.body;
  if (!body) return undefined;
  const { sources, sql, output } = JSON.parse(body) as { sources: Record<string, unknown>; sql?: string; output?: { format: string } };
  const [[table, source] = [], another] = Object.entries(sources);
  const isSample = !another && JSON.stringify(source) === JSON.stringify(OBJECT);
  return sql && table && isSample && output?.format === "json" ? { sql, options: { table } } : undefined;
}

/** The query in a sample, if the browser can run it: over the sample file alone, for rows. */
export function queryIn(code: string, language = ""): Query | undefined {
  if (language === "sql") return { sql: code, options: {} };
  return language === "sh" ? (commandQuery(code) ?? requestQuery(code)) : undefined;
}
