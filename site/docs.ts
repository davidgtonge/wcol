/** The Docs pages: files of `docs/`, which GitHub shows too, drawn as pages of the site. */

import fs from "node:fs";
import path from "node:path";
import { Lexer, Parser, Renderer, type Token, type Tokens } from "marked";
import { escaped, sqlHtml } from "../src/browser/highlight.ts";
import { contents, type Entry } from "./contents.ts";
import { featureTable } from "./features.ts";
import { GITHUB, MAIN, RELEASE, snippet } from "./pages.ts";
import type { Page } from "./walkthroughs/index.ts";

export const DOCS = path.join(import.meta.dirname, "../docs");

/** The files, in reading order, and what each is about. */
const FILES = {
  install: "get the program for Linux, Mac or Windows, and check that it works.",
  command: "query a file, read the answer, and set the memory and threads.",
  queries: "a tour of the SQL that runs, what to write in place of what does not, and the differences from DuckDB.",
  sql: "every rule, and the types of columns.",
  browser: "query files in a web page of your own.",
  deploy: "from nothing to a first query, what it creates, and how to remove it.",
  "job-api": "send queries over HTTP, follow them, and handle errors.",
  transform: "turn files into other files: filter, group, sort and split them.",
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

/** Code to copy has a copy button, and what a command prints has none. */
function codeHtml(text: string, language = ""): string {
  if (language === "json" || language === "text") return `<pre><code>${escaped(text)}</code></pre>`;
  if (language === "sh") return snippet(text);
  return snippet(text, language === "sql" ? sqlHtml : escaped);
}

class SiteRenderer extends Renderer {
  override heading({ depth, text, tokens }: Tokens.Heading): string {
    return `<h${depth} id="${idOf(text)}">${this.parser.parseInline(tokens)}</h${depth}>\n`;
  }
  override code({ text, lang }: Tokens.Code): string {
    return `${codeHtml(text, lang)}\n`;
  }
  override table(token: Tokens.Table): string {
    return `<div class="scroll">${super.table(token)}</div>\n`;
  }
  override link(token: Tokens.Link): string {
    return super.link({ ...token, href: siteLink(token.href) });
  }
}

const html = (tokens: Token[]): string => Parser.parse(tokens, { renderer: new SiteRenderer() });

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
  return codeHtml(commands.text, commands.lang);
};

const partEntry = ([heading]: Token[]): Entry => {
  const { text, tokens } = heading as Tokens.Heading;
  return { href: `#${idOf(text)}`, title: Parser.parseInline(tokens) };
};

const INDEX = { route: "/docs/", title: "Docs" };

/** The page that lists the others, and says what each host runs. */
function indexPage(docs: readonly (Doc & { readonly name: Name })[]): string {
  return `<h1>${INDEX.title}</h1>
<p>WCOL answers SQL queries over Parquet files. Start with <a href="${routeOf("install")}">installing it</a>, or try it in the <a href="/playground/">playground</a> first.</p>
<ul>
${docs.map(({ name, title }) => `<li><a href="${routeOf(name)}">${title}</a>: ${FILES[name]}</li>`).join("\n")}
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
      body: [html(intro), ...parts.map((part) => `<section>\n${html(part)}</section>\n`)].join(""),
      parts: parts.map(partEntry),
    })),
  ];
  const neighbour = (at: number, rel: "prev" | "next") => (all[at] ? `<a rel="${rel}" href="${all[at].route}">${all[at].title}</a>` : "");
  return all.map(({ route, title, body }, at) => ({
    route,
    title,
    body: `<link rel="stylesheet" href="/docs.css">
${contents("Contents", all.map((page, other) => (other === at ? { ...page, href: route, current: true } : { href: page.route, title: page.title })))}
${body}
<nav class="neighbours" aria-label="Previous and next page">${neighbour(at - 1, "prev")}${neighbour(at + 1, "next")}</nav>`,
  }));
}
