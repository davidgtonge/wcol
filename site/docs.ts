/** The Docs pages: files of `docs/`, which GitHub shows too, drawn as pages of the site. */

import fs from "node:fs";
import path from "node:path";
import { Lexer, Parser, Renderer, type Token, type Tokens } from "marked";
import { escaped, shellHtml, sqlHtml } from "../src/browser/highlight.ts";
import { contents, type Entry } from "./contents.ts";
import { featureTable } from "./features.ts";
import { codeBox, GITHUB, MAIN, RELEASE, snippet } from "./pages.ts";
import { queryIn } from "./samples.ts";
import type { Page } from "./walkthroughs/index.ts";

export const DOCS = path.join(import.meta.dirname, "../docs");

/** The files, in reading order, and what each is about. */
const FILES = {
  install: "Get the program for Linux, Mac or Windows, and check that it works.",
  command: "Query a file, read the answer, and set the memory and threads.",
  queries: "A tour of the SQL that runs, what to write in place of what does not, and the differences from DuckDB.",
  sql: "Every rule, and the types of columns.",
  python: "Query files from Python, and load the answers into Polars or pandas.",
  browser: "Query files in a web page of your own.",
  deploy: "From nothing to a first query, what it creates, and how to remove it.",
  "job-api": "Send queries over HTTP, follow them, and handle errors.",
  transform: "Turn files into other files: filter, group, sort and split them.",
  server: "Keep tables open and answer SQL over HTTP. Built from source, as no release has it yet.",
  athena: "Answer Athena's queries on your own machine where WCOL can, and let Athena run the rest. Not yet tried in a real AWS account.",
  adbc: "Load WCOL in a program that speaks ADBC, and query a folder of Parquet files. A prototype.",
  changelog: "What each release added, fixed and made faster.",
} as const;

type Name = keyof typeof FILES;
const NAMES = Object.keys(FILES) as Name[];

const routeOf = (name: Name) => `/docs/${name}/`;

/** The id GitHub gives a heading, so that one link works in both places. */
const idOf = (heading: string) => heading.toLowerCase().replace(/[^\p{L}\p{N} _-]/gu, "").replaceAll(" ", "-");

/** Where a link in one of the files leads from the site: a page of the site if there is one, or else GitHub. */
function siteLink(href: string): string {
  const [, name, hash = ""] = /^([\w-]+)\.md(#.*)?$/.exec(href) ?? [];
  if (NAMES.includes(name as Name)) return `${routeOf(name as Name)}${hash}`;
  if (href.startsWith("https://wcol.dev/")) return new URL(href).pathname + new URL(href).hash;
  return href.startsWith("#") ? href : new URL(href, `${MAIN}/docs/`).href;
}

/** What a sample is, or where it runs. */
const LABELS: Readonly<Record<string, string>> = { sql: "SQL", sh: "Terminal", powershell: "PowerShell", js: "Node.js", python: "Python", html: "Your web page", toml: "Settings" };

function labelOf(code: string, language: string): string {
  if (language === "sh" && !code.includes("wcol-server") && /\bwrangler\b|\bWCOL_|run deploy\b/.test(code)) return "Your Cloudflare account";
  const label = LABELS[language];
  if (!label) throw new Error(`a sample is in ${language || "no language"}: say what that is in site/docs.ts`);
  return label;
}

const PAINT: Readonly<Record<string, (code: string) => string>> = { sql: sqlHtml, sh: shellHtml };

/** The line under a sample that runs, where run.ts says how a run went. The first on a page says what the button does. */
const NOTE = `<p class="note" role="status"></p>`;
const FIRST_NOTE = `<p class="note" role="status">Run answers this query in your browser, from the sample file. You can change the query first.</p>`;

/** A sample's box, with `printed`, its answer's HTML, under it. One whose query the browser can run has it marked for run.ts. */
function sampleHtml(code: string, language: string, printed: string): string {
  const painted = (PAINT[language] ?? escaped)(code);
  const answer = printed && `<div class="answer">${printed}</div>`;
  const query = queryIn(code, language);
  if (!query) return codeBox(labelOf(code, language), painted, answer);
  const sql = sqlHtml(query.sql);
  if (!painted.includes(sql) || !answer) throw new Error(`a sample's query is not as written in its code, or has no answer under it: ${code}`);
  const marked = painted.replace(sql, () => `<code class="sql" data-options='${JSON.stringify(query.options)}'>${sql}</code>`);
  return codeBox(labelOf(code, language), marked, answer + NOTE);
}

/** A sample, and what it printed. */
type Sample = Tokens.Code & { readonly printed?: Token };

const isPrinted = (token: Token): boolean => token.type === "table" || (token.type === "code" && ["json", "text"].includes((token as Tokens.Code).lang ?? ""));

/** `tokens` without the space between them, each sample with the answer right under it. */
function withAnswers(tokens: readonly Token[]): Token[] {
  const written = tokens.filter(({ type }) => type !== "space");
  const isAnswer = (at: number) => isPrinted(written[at]!) && written[at - 1]?.type === "code" && !isPrinted(written[at - 1]!);
  return written.flatMap((token, at) => {
    if (isAnswer(at)) return [];
    return token.type === "code" && at + 1 < written.length && isAnswer(at + 1) ? [{ ...token, printed: written[at + 1] }] : [token];
  });
}

class SiteRenderer extends Renderer {
  override heading({ depth, text, tokens }: Tokens.Heading): string {
    return `<h${depth} id="${idOf(text)}">${this.parser.parseInline(tokens)}</h${depth}>\n`;
  }
  override code({ text, lang = "", printed }: Sample): string {
    if (lang === "json" || lang === "text") return `<pre><code>${escaped(text)}</code></pre>`;
    return `${sampleHtml(text, lang, printed ? this.parser.parse([printed]) : "")}\n`;
  }
  override codespan({ text }: Tokens.Codespan): string {
    return `<code${text.length < 22 ? ' class="short"' : ""}>${escaped(text)}</code>`;
  }
  override table(token: Tokens.Table): string {
    return `<div class="scroll">${super.table(token)}</div>\n`;
  }
  override link(token: Tokens.Link): string {
    return super.link({ ...token, href: siteLink(token.href) });
  }
}

const html = (tokens: Token[]): string => Parser.parse(withAnswers(tokens), { renderer: new SiteRenderer() });

const isHeading = (token: Token): token is Tokens.Heading => token.type === "heading";

/** A file's title, the text under it, and a part for each `##` heading. */
type Doc = { readonly title: string; readonly intro: Token[]; readonly parts: readonly Token[][] };

function readDoc(name: Name): Doc {
  const tokens: Token[] = Lexer.lex(fs.readFileSync(path.join(DOCS, `${name}.md`), "utf8"));
  const starts = tokens.flatMap((token, at) => (isHeading(token) && token.depth === 2 ? [at] : []));
  const title = tokens.find(isHeading);
  if (!title) throw new Error(`docs/${name}.md has no title`);
  return { title: title.text, intro: tokens.slice(0, starts[0]), parts: starts.map((at, part) => tokens.slice(at, starts[part + 1])) };
}

/** The commands at the top of the install page, which the home page shows too. */
export const quickstart = (): string => {
  const commands = readDoc("install").intro.find((token) => token.type === "code") as Tokens.Code;
  return snippet(commands.text);
};

const partEntry = ([heading]: Token[]): Entry => {
  const { text, tokens } = heading as Tokens.Heading;
  return { href: `#${idOf(text)}`, title: Parser.parseInline(tokens) };
};

const INDEX = { route: "/docs/", title: "Docs" };

/** The page that lists the others, and says what each host runs. */
function indexPage(docs: readonly (Doc & { readonly name: Name })[]): string {
  return `<h1>${INDEX.title}</h1>
<p>WCOL answers SQL queries over Parquet, CSV and Iceberg. Start with <a href="${routeOf("install")}">installing it</a>, or try it in the <a href="/playground/">playground</a> first.</p>
<ul class="pages">
${docs.map(({ name, title }) => `<li><a href="${routeOf(name)}">${title}</a> <span>${FILES[name]}</span></li>`).join("\n")}
</ul>

<section>
<h2 id="features">What is supported</h2>
<p>This is what ${RELEASE} runs. What it cannot run, it refuses with an error that says why.</p>
${featureTable()}
</section>

<section>
<h2 id="more">More to read</h2>
<ul>
<li><a href="/how-it-works/">How it works</a>, and the <a href="${MAIN}/docs/architecture.md">architecture document</a> for people who work on it</li>
<li><a href="${MAIN}/ROADMAP.md">Roadmap</a></li>
<li><a href="${GITHUB}/issues">Questions and problems</a></li>
</ul>
</section>`;
}

export function docsPages(): readonly Page[] {
  const docs = NAMES.map((name) => ({ name, ...readDoc(name) }));
  const all = [
    { ...INDEX, body: indexPage(docs), parts: [{ href: "#features", title: "What is supported" }, { href: "#more", title: "More to read" }] },
    ...docs.map(({ name, title, intro, parts }) => ({
      route: routeOf(name),
      title,
      body: [html(intro).replace("</h1>", `</h1>\n<p class="lead">${FILES[name]}</p>`), ...parts.map((part) => `<section>\n${html(part)}</section>\n`)].join("").replace(NOTE, FIRST_NOTE),
      parts: parts.map(partEntry),
    })),
  ];
  const neighbour = (at: number, rel: "prev" | "next") => (all[at] ? `<a rel="${rel}" href="${all[at].route}">${all[at].title}</a>` : "");
  return all.map(({ route, title, body }, at) => ({
    route,
    title,
    body: `<link rel="stylesheet" href="/docs.css">
<script type="module" src="/run.js"></script>
${contents("Contents", all.map((page, other) => (other === at ? { ...page, href: route, current: true } : { href: page.route, title: page.title })))}
${body}
<nav class="neighbours" aria-label="Previous and next page">${neighbour(at - 1, "prev")}${neighbour(at + 1, "next")}</nav>`,
  }));
}
