/** The tasks of a query, drawn from its plan. walkthroughs.css colours it. */

/** What the figure draws. Row groups and scans are numbered from 0 here, and from 1 in the figure. */
export type Drawn = {
  readonly rowGroups: readonly { readonly note: string; readonly read: boolean }[];
  /** The row groups each scan reads. */
  readonly scans: readonly (readonly number[])[];
  readonly reducers: number;
};

/** The steps at which each stage stands out, as a `data-at`. */
export type Stages = { readonly rowGroups: string; readonly scans: string; readonly split: string; readonly reducers: string; readonly finaliser: string };

const WIDTH = 400;
const HEIGHT = 36;
/** From the top of one row of boxes to the next. */
const STEP = 78;

type Box = { readonly x: number; readonly width: number; readonly y: number };

/** `count` boxes in the row `row`, in the middle of the figure. */
function boxes(count: number, row: number): readonly Box[] {
  const gap = count > 4 ? 4 : 8;
  const width = Math.min(110, (WIDTH - 2 - gap * (count - 1)) / count);
  const left = (WIDTH - count * width - (count - 1) * gap) / 2;
  return Array.from({ length: count }, (_, at) => ({ x: left + at * (width + gap), width, y: 1 + row * STEP }));
}

const middle = ({ x, width }: Box) => x + width / 2;
const at = (value: number) => value.toFixed(1);

function drawBox({ x, width, y }: Box, name: string, note = "", kind = "task"): string {
  const text = (line: string, dy: number, look: string) => `<text class="${look}" x="${at(x + width / 2)}" y="${y + dy}">${line}</text>`;
  return `<rect class="${kind}" x="${at(x)}" y="${y}" width="${at(width)}" height="${HEIGHT}" rx="4"/>${text(name, note ? 15 : 22, "name")}${note ? text(note, 29, "note") : ""}`;
}

const drawLines = (pairs: readonly (readonly [Box, Box])[]) =>
  `<path d="${pairs.map(([from, to]) => `M${at(middle(from))} ${from.y + HEIGHT}L${at(middle(to))} ${to.y}`).join("")}"/>`;

export function planFigure({ rowGroups, scans, reducers }: Drawn, caption: string, stages?: Stages): string {
  const groupBoxes = boxes(rowGroups.length, 0);
  const scanBoxes = boxes(scans.length, 1);
  const reducerBoxes = boxes(reducers, 2);
  const [finaliser] = boxes(1, reducers > 0 ? 3 : 2) as [Box];
  const every = (from: readonly Box[], to: readonly Box[]) => from.flatMap((one) => to.map((other) => [one, other] as const));

  const stage = (name: keyof Stages, marks: string) => `<g${stages ? ` data-at="${stages[name]}"` : ""}>${marks}</g>`;
  const drawn = [
    stage("rowGroups", rowGroups.map(({ note, read }, group) => drawBox(groupBoxes[group]!, `Row group ${group + 1}`, note, read ? "data" : "data skipped")).join("")),
    stage("scans", drawLines(scans.flatMap((units, scan) => units.map((unit) => [groupBoxes[unit]!, scanBoxes[scan]!] as const))) + scanBoxes.map((box, scan) => drawBox(box, `Scan ${scan + 1}`)).join("")),
    stage("split", drawLines(reducers > 0 ? every(scanBoxes, reducerBoxes) : every(scanBoxes, [finaliser]))),
    stage("reducers", reducerBoxes.map((box, reducer) => drawBox(box, reducers > 8 ? `${reducer + 1}` : `Reducer ${reducer + 1}`)).join("")),
    stage("finaliser", (reducers > 0 ? drawLines(every(reducerBoxes, [finaliser])) : "") + drawBox(finaliser, "Finaliser")),
  ];
  return `<figure>
<svg class="plan" viewBox="0 0 ${WIDTH} ${finaliser.y + HEIGHT + 1}" role="img" aria-label="${caption}">${drawn.join("\n")}</svg>
<figcaption>${caption}</figcaption>
</figure>`;
}
