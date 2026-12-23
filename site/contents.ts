/** The list of links beside a page's text. In a narrow window a button opens it. */

export type Entry = { readonly href: string; readonly title: string; readonly current?: boolean; readonly parts?: readonly Entry[] };

const list = (entries: readonly Entry[]): string =>
  `<ul>${entries.map(({ href, title, current, parts = [] }) => `<li><a href="${href}"${current ? ' aria-current="page"' : ""}>${title}</a>${parts.length > 0 ? list(parts) : ""}</li>`).join("")}</ul>`;

/** Each `<section>` of the page whose first element is a heading needs an entry with that heading's id (contents.js). */
export const contents = (label: string, entries: readonly Entry[]): string => `<link rel="stylesheet" href="/contents.css">
<script type="module" src="/contents.js"></script>
<div class="contents-bar"><button type="button" popovertarget="contents">${label}</button></div>
<nav id="contents" popover aria-label="${label}">${list(entries)}</nav>`;
