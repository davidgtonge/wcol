const NAV = [
  { href: "/", label: "Overview" },
  { href: "/architecture/", label: "Architecture" },
  { href: "/benchmarks/", label: "Benchmarks" },
  { href: "/docs/", label: "Docs" },
  { href: "/playground/", label: "Playground" },
  { href: "/engineering/", label: "Engineering" },
] as const;

export function page(title: string, path: string, body: string, opts?: { wide?: boolean; description?: string }): string {
  const nav = NAV.map(
    (item) =>
      `<a href="${item.href}"${path === item.href || (item.href !== "/" && path.startsWith(item.href)) ? ' aria-current="page"' : ""}>${item.label}</a>`,
  ).join("\n      ");
  const mainClass = opts?.wide ? ' class="wide"' : "";
  const desc = opts?.description ?? "WCOL — open-source columnar SQL execution engine in Rust. Bounded memory, sans-I/O tasks, native, browser, and Cloudflare execution.";
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escapeHtml(title)} · WCOL</title>
<meta name="description" content="${escapeHtml(desc)}">
<link rel="icon" href="data:,">
<link rel="stylesheet" href="/assets/site.css">
</head>
<body>
<header class="site-header">
  <nav aria-label="Primary">
    <a class="brand" href="/">WCOL</a>
    ${nav}
  </nav>
</header>
<main${mainClass}>
${body}
</main>
<footer class="site-footer">
  <span>WCOL · MIT license · Rust columnar SQL engine</span>
  <span><a href="https://github.com/davidgtonge/wcol">github.com/davidgtonge/wcol</a> · <a href="/benchmarks/">CI results</a> · <a href="/engineering/">Engineering diary</a></span>
</footer>
</body>
</html>
`;
}

export function escapeHtml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

/** Turn markdown body into a document page with back-link breadcrumb. */
export function docPage(title: string, path: string, htmlBody: string, parent?: { href: string; label: string }): string {
  const crumb = parent
    ? `<p class="meta"><a href="${parent.href}">← ${escapeHtml(parent.label)}</a></p>\n`
    : "";
  return page(title, path, `${crumb}<article class="doc-body">\n<h1>${escapeHtml(title)}</h1>\n${htmlBody}\n</article>`, { wide: true });
}
