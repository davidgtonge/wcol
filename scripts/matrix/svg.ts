/**
 * The few SVG pieces the matrix's charts are drawn with (`charts.ts`): a themed card, scales,
 * axes, markers and wrapped text. Pure and deterministic: the same input gives the same bytes.
 *
 * The card carries its own surface, inks and engine colours, light by default and dark under
 * `prefers-color-scheme: dark`, so it reads in GitHub's light and dark themes alike. Engine
 * colours are the reference palette's first slots, fixed by engine (never by rank), validated
 * for colour-vision deficiency in both modes; each engine also has its own marker shape, so
 * identity never rests on colour alone.
 */
import type { Engine } from "./schema.ts";

export const esc = (text: string): string =>
  text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;");

/** A coordinate, to a tenth of a pixel. */
export const n = (value: number): string => String(Math.round(value * 10) / 10);

const STYLE = `
.bg{fill:#ffffff;stroke:rgba(11,11,11,0.10)}
.ink{fill:#191919}.ink2{fill:#666666}
.grid{stroke:#e7e7e7;stroke-width:1}.axis{stroke:#c2c2c2;stroke-width:1}
.cell-none{fill:#f3f3f3}.cell-ink-none{fill:#5c5c5c}.cell-ink-light{fill:#ffffff}.cell-ink-dark{fill:#191919}
.e-wcol{--c:#257de0}.e-duckdb{--c:#f47230}.e-clickhouse{--c:#00b894}.e-polars{--c:#f2a600}.e-datafusion{--c:#ee7fac}
.line{fill:none;stroke:var(--c);stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.mark{fill:var(--c);stroke:#ffffff;stroke-width:2}.hollow{fill:#ffffff;stroke:var(--c);stroke-width:2}
.bar{fill:var(--c)}
.ref{stroke:#9c9c9c;stroke-width:1}
.s1{fill:#cce3fd}.s2{fill:#9dc8f7}.s3{fill:#6aabf1}.s4{fill:#338ced}.s5{fill:#2370cd}.s6{fill:#1757ac}.s7{fill:#0e3d7e}
text{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;font-variant-numeric:tabular-nums}
@media (prefers-color-scheme: dark){
.bg{fill:#191919;stroke:rgba(255,255,255,0.10)}
.ink{fill:#efefef}.ink2{fill:#9c9c9c}
.grid{stroke:#303030}.axis{stroke:#474747}
.cell-none{fill:#262626}.cell-ink-none{fill:#bdbdbd}
.e-wcol{--c:#338ced}.e-duckdb{--c:#e76624}.e-clickhouse{--c:#00a888}.e-polars{--c:#d28e05}.e-datafusion{--c:#e24d8b}
.mark{stroke:#191919}.hollow{fill:#191919}
.ref{stroke:#666666}
}`;

/** The order engines take in legends. */
export const ENGINE_ORDER: readonly Engine[] = ["wcol", "duckdb", "clickhouse", "polars", "datafusion"];

/** An engine's marker at (x, y), filled or hollow, with a tooltip. */
export function marker(engine: Engine, x: number, y: number, filled: boolean, tip: string): string {
  const kind = filled ? "mark" : "hollow";
  const title = `<title>${esc(tip)}</title>`;
  const at = `class="e-${engine} ${kind}"`;
  switch (engine) {
    case "wcol":
      return `<circle ${at} cx="${n(x)}" cy="${n(y)}" r="4.5">${title}</circle>`;
    case "duckdb":
      return `<rect ${at} x="${n(x - 4)}" y="${n(y - 4)}" width="8" height="8" rx="1">${title}</rect>`;
    case "clickhouse":
      return `<path ${at} d="M${n(x)} ${n(y - 5.5)}L${n(x + 5)} ${n(y + 3.5)}L${n(x - 5)} ${n(y + 3.5)}Z">${title}</path>`;
    case "polars":
      return `<path ${at} d="M${n(x)} ${n(y - 5.5)}L${n(x + 5.5)} ${n(y)}L${n(x)} ${n(y + 5.5)}L${n(x - 5.5)} ${n(y)}Z">${title}</path>`;
    case "datafusion":
      return `<path ${at} d="M${n(x - 4.5)} ${n(y - 4.5)}L${n(x + 4.5)} ${n(y + 4.5)}M${n(x + 4.5)} ${n(y - 4.5)}L${n(x - 4.5)} ${n(y + 4.5)}" style="fill:none;stroke:var(--c);stroke-width:2.5">${title}</path>`;
  }
}

export function text(x: number, y: number, content: string, options: { cls?: string; size?: number; anchor?: "start" | "middle" | "end"; weight?: number } = {}): string {
  const anchor = options.anchor && options.anchor !== "start" ? ` text-anchor="${options.anchor}"` : "";
  const weight = options.weight ? ` font-weight="${options.weight}"` : "";
  return `<text class="${options.cls ?? "ink"}" x="${n(x)}" y="${n(y)}" font-size="${options.size ?? 11}"${anchor}${weight}>${esc(content)}</text>`;
}

/** `content` broken into lines of at most `width` pixels at `size`, by words. */
export function wrap(content: string, width: number, size = 11): string[] {
  const perLine = Math.max(10, Math.floor(width / (size * 0.55)));
  const lines: string[] = [];
  for (const paragraph of content.split("\n")) {
    let line = "";
    for (const word of paragraph.split(" ")) {
      if (line.length > 0 && line.length + 1 + word.length > perLine) {
        lines.push(line);
        line = word;
      } else line = line.length === 0 ? word : `${line} ${word}`;
    }
    lines.push(line);
  }
  return lines;
}

/** The whole figure: a card with its title and subtitle above `body` and the caption below. */
export function figure(width: number, bodyHeight: number, head: { title: string; subtitle: string }, body: string, caption: string): string {
  const subtitle = wrap(head.subtitle, width - 40, 12);
  const top = 34 + subtitle.length * 16 + 8;
  const notes = wrap(caption, width - 40, 10.5);
  const height = top + bodyHeight + 14 + notes.length * 14 + 12;
  return [
    `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${n(height)}" viewBox="0 0 ${width} ${n(height)}" role="img" aria-label="${esc(head.title)}">`,
    `<title>${esc(head.title)}</title>`,
    `<style>${STYLE}</style>`,
    `<rect class="bg" x="0.5" y="0.5" width="${width - 1}" height="${n(height - 1)}" rx="8"/>`,
    text(20, 28, head.title, { size: 16, weight: 600 }),
    ...subtitle.map((line, at) => text(20, 48 + at * 16, line, { cls: "ink2", size: 12 })),
    `<g transform="translate(0 ${n(top)})">${body}</g>`,
    ...notes.map((line, at) => text(20, top + bodyHeight + 18 + at * 14, line, { cls: "ink2", size: 10.5 })),
    `</svg>`,
    "",
  ].join("\n");
}

/** A scale from data to pixels: log (base 2 or 10) or linear. */
export type Scale = { readonly at: (value: number) => number; readonly ticks: readonly number[]; readonly format: (value: number) => string };

export function logScale(min: number, max: number, from: number, to: number, base: 2 | 10, format: (value: number) => string): Scale {
  const lo = Math.log(min) / Math.log(base);
  const hi = Math.log(max) / Math.log(base);
  const span = hi - lo || 1;
  const ticks: number[] = [];
  if (base === 2) for (let power = Math.ceil(lo - 1e-9); power <= hi + 1e-9; power++) ticks.push(base ** power);
  else
    for (let power = Math.floor(lo); power <= Math.ceil(hi); power++)
      for (const step of [1, 2, 5]) {
        const tick = step * 10 ** power;
        if (tick >= min * 0.999 && tick <= max * 1.001) ticks.push(tick);
      }
  return { at: (value) => from + ((Math.log(value) / Math.log(base) - lo) / span) * (to - from), ticks, format };
}

export function linearScale(min: number, max: number, from: number, to: number, ticks: readonly number[], format: (value: number) => string): Scale {
  const span = max - min || 1;
  return { at: (value) => from + ((value - min) / span) * (to - from), ticks, format };
}

/** Log bounds that hold every value with a little room, widened to at least a factor `span`. */
export function logBounds(values: readonly number[], span = 4): [number, number] {
  const lo = Math.min(...values);
  const hi = Math.max(...values);
  const centre = Math.sqrt(lo * hi);
  const ratio = Math.max(span, (hi / lo) * 1.6);
  return [centre / Math.sqrt(ratio), centre * Math.sqrt(ratio)];
}

export const bytes = (value: number): string => {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  let scaled = value;
  while (scaled >= 1024 && unit < units.length - 1) {
    scaled /= 1024;
    unit += 1;
  }
  return `${Number.isInteger(scaled) ? scaled : scaled.toFixed(scaled < 10 ? 1 : 0)} ${units[unit]}`;
};

export const seconds = (ms: number): string => {
  const s = ms / 1000;
  return s >= 100 ? `${s.toFixed(0)} s` : s >= 10 ? `${s.toFixed(1)} s` : s >= 1 ? `${s.toFixed(2)} s` : `${(ms).toFixed(ms < 10 ? 1 : 0)} ms`;
};
