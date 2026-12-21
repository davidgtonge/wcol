/**
 * Engineering diary catalog: concise design records (docs/diary/decisions/*.md)
 * and architectural experiments (docs/diary/experiments/*.md), grouped by area,
 * alongside long-form essays, interactive explainers, and curated links.
 */

import fs from "node:fs";
import path from "node:path";

export const DIARY_AREAS = [
  {
    id: "aggregation",
    title: "Aggregation & hash tables",
    description: "Partial frames, group tables, combiners, hash indexes, ranking, and distinct sketches.",
  },
  {
    id: "memory-spill",
    title: "Memory bounds & spill",
    description: "Task memory floors and grants, allocator & THP behavior, 16-way hash spill, and R2 extents.",
  },
  {
    id: "parquet-scan",
    title: "Parquet, codecs & scan",
    description: "Sans-I/O page arena, decompression codecs, SIMD targets, and regex filtering.",
  },
  {
    id: "planning-runtime",
    title: "Planning, runtime & benchmarking",
    description: "Unified sans-I/O host, SQL planner choices, deterministic speed gates, and cross-engine profiling.",
  },
] as const;

export type DiaryAreaId = (typeof DIARY_AREAS)[number]["id"];

const AREA_IDS = new Set<string>(DIARY_AREAS.map((a) => a.id));

const KIND_ORDER: Record<string, number> = {
  adopted: 0,
  partial: 1,
  open: 2,
  rejected: 3,
};

export type EngineeringEntry = {
  title: string;
  href: string;
  kind: string;
  area?: DiaryAreaId;
  /** Short decision line shown on the /engineering/ index. */
  summary?: string;
  /** Repo-relative markdown path, if rendered via mdDoc. */
  rel?: string;
};

const ESSAYS: { rel: string; route: string; title?: string; summary: string }[] = [
  {
    rel: "docs/explainers/doing-less-work.md",
    route: "/engineering/doing-less-work/",
    summary: "How instruction-per-row profiling led to fewer bytes moved, simpler formats, and faster ClickBench runs.",
  },
  {
    rel: "docs/article.md",
    route: "/engineering/serverless-query-engine/",
    title: "Building a serverless columnar SQL engine on Cloudflare Durable Objects",
    summary: "Origins of WCOL: from a 100 KB Wasm prototype to distributed Durable Objects on Cloudflare.",
  },
];

const EXPLAINER_HTML = [
  { file: "01-sql-to-graph.html", title: "SQL to physical execution graph" },
  { file: "02-exchanges.html", title: "Hash exchanges and work distribution" },
  { file: "03-parquet.html", title: "Parquet footer, Thrift Compact Protocol, and column pages" },
  { file: "04-streaming.html", title: "Bounded streaming and backpressure" },
  { file: "05-one-graph-two-hosts.html", title: "One graph across native threads and Durable Objects" },
  { file: "v2-data-flow.html", title: "Scanner internals and borrowed column views" },
] as const;

const CURATED: EngineeringEntry[] = [
  {
    title: "Window functions (increment one): ROW_NUMBER, RANK, DENSE_RANK and frame aggregates",
    href: "https://github.com/davidgtonge/wcol/pull/81",
    kind: "PR",
  },
  {
    title: "Benchmark notes: CI full hits, ClickHouse lab run, and GCP history",
    href: "/docs/benchmarks/",
    kind: "benchmarks",
  },
  {
    title: "Cloudflare production cold vs warm pool against Amazon Athena (37 ClickBench queries)",
    href: "/results/cloudflare-vs-athena-cold.csv",
    kind: "data",
  },
  {
    title: "Native multi-core host: scheduling tasks, zero-copy double-buffered edges, and memory grants",
    href: "/docs/native-host/",
    kind: "docs",
  },
];

const HOME_HIGHLIGHT_HREFS = [
  "/engineering/partitioned-spill/",
  "/engineering/experiments/per-key-aggregation-runs/",
  "/engineering/experiments/strict-memory-thp-and-fair-grants/",
  "/engineering/experiments/staged-aggregation-labs/",
  "/engineering/parquet-scanner/",
  "/engineering/experiments/spill-compression-lz4-vs-numlz/",
  "/engineering/experiments/hashbrown-vs-custom-index/",
  "/engineering/unified-sans-io-host/",
];

function titleFromMarkdown(text: string, fallback: string): string {
  const m = text.match(/^#\s+(.+)\s*$/m);
  return m
    ? m[1]!
        .replace(/:\s*design\s*$/i, "")
        .replace(/`([^`]+)`/g, "$1")
        .trim()
    : fallback;
}

function parseDiaryNote(
  root: string,
  rel: string,
  routePrefix: string,
  defaultKind: string,
): EngineeringEntry {
  const text = fs.readFileSync(path.join(root, rel), "utf8");
  const slug = path.basename(rel, ".md");
  const title = titleFromMarkdown(text, slug);

  const areaMatch = text.match(/<!--\s*area:\s*([a-z0-9-]+)\s*-->/i);
  const rawArea = areaMatch?.[1]?.toLowerCase();
  const area = rawArea && AREA_IDS.has(rawArea) ? (rawArea as DiaryAreaId) : "planning-runtime";

  const metaLine = text.match(/^>\s*(.+)$/m)?.[1] ?? "";
  const verdictMatch = metaLine.match(/\*\*(Adopted|Rejected|Partial|Open)\*\*/i);
  const kind = verdictMatch ? verdictMatch[1]!.toLowerCase() : defaultKind;

  const decisionSection = text.match(/^##\s+Decision\s*\n+([^\n]+)/m)?.[1]?.trim();
  const summary = decisionSection
    ?.replace(/\[([^\]]+)\]\([^)]+\)/g, "$1")
    .replace(/`([^`]+)`/g, "$1")
    .replace(/\*\*([^*]+)\*\*/g, "$1");

  return {
    title,
    href: `${routePrefix}${slug}/`,
    kind,
    area,
    summary,
    rel,
  };
}

function loadDiaryDir(
  root: string,
  dirRel: string,
  routePrefix: string,
  defaultKind: string,
): EngineeringEntry[] {
  const dir = path.join(root, dirRel);
  if (!fs.existsSync(dir)) return [];
  return fs
    .readdirSync(dir)
    .filter((f) => f.endsWith(".md"))
    .sort()
    .map((f) => parseDiaryNote(root, `${dirRel}/${f}`, routePrefix, defaultKind));
}

export function buildEngineeringCatalog(root: string): EngineeringEntry[] {
  const entries: EngineeringEntry[] = [
    ...loadDiaryDir(root, "docs/diary/decisions", "/engineering/", "adopted"),
    ...loadDiaryDir(root, "docs/diary/experiments", "/engineering/experiments/", "open"),
  ];

  for (const essay of ESSAYS) {
    const full = path.join(root, essay.rel);
    if (!fs.existsSync(full)) continue;
    const text = fs.readFileSync(full, "utf8");
    entries.push({
      title: essay.title ?? titleFromMarkdown(text, path.basename(essay.rel, ".md")),
      href: essay.route,
      kind: "essay",
      summary: essay.summary,
      rel: essay.rel,
    });
  }

  for (const ex of EXPLAINER_HTML) {
    entries.push({
      title: ex.title,
      href: `/explainers/${ex.file}`,
      kind: "interactive",
    });
  }

  entries.push(...CURATED);

  const seenHref = new Set<string>();
  return entries.filter((e) => {
    if (seenHref.has(e.href)) return false;
    seenHref.add(e.href);
    return true;
  });
}

export function entriesByArea(catalog: EngineeringEntry[]): {
  area: (typeof DIARY_AREAS)[number];
  entries: EngineeringEntry[];
}[] {
  return DIARY_AREAS.map((area) => {
    const entries = catalog
      .filter((e) => e.area === area.id)
      .sort((a, b) => {
        const ka = KIND_ORDER[a.kind] ?? 99;
        const kb = KIND_ORDER[b.kind] ?? 99;
        if (ka !== kb) return ka - kb;
        return a.title.localeCompare(b.title);
      });
    return { area, entries };
  });
}

export function essayAndExplainerEntries(catalog: EngineeringEntry[]): EngineeringEntry[] {
  return catalog.filter((e) => e.kind === "essay" || e.kind === "interactive");
}

export function curatedEntries(catalog: EngineeringEntry[]): EngineeringEntry[] {
  return catalog.filter((e) => !e.area && e.kind !== "essay" && e.kind !== "interactive");
}

export function homeHighlights(catalog: EngineeringEntry[]): EngineeringEntry[] {
  const byHref = new Map(catalog.map((e) => [e.href, e]));
  const picked = HOME_HIGHLIGHT_HREFS.map((h) => byHref.get(h)).filter(
    (e): e is EngineeringEntry => Boolean(e),
  );
  return picked.length > 0 ? picked : catalog.filter((e) => e.area).slice(0, 8);
}

export function engineeringDocsToRender(catalog: EngineeringEntry[]): EngineeringEntry[] {
  return catalog.filter((e) => e.rel && e.href.startsWith("/engineering/"));
}
