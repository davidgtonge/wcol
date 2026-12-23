/** SQL and shell snippets as HTML, for the site's pages as they are built and for the playground's SQL box. */

const KEYWORDS =
  "SELECT DISTINCT FROM WHERE GROUP HAVING ORDER BY LIMIT OFFSET WITH AS AND OR NOT IN EXISTS BETWEEN LIKE IS NULL CASE WHEN THEN ELSE END ASC DESC OVER PARTITION ROWS RANGE PRECEDING FOLLOWING UNBOUNDED CURRENT ROW JOIN INNER LEFT ON USING UNION ALL INTERSECT EXCEPT DATE TIMESTAMP INTERVAL TRUE FALSE";

/** A group's name is its pieces' class, `hl-<name>`. */
const SQL = new RegExp(
  String.raw`(?<comment>--.*|/\*[^]*?(?:\*/|$))|(?<string>'(?:[^']|'')*'?)|"[^"]*"?|(?<number>\b\d+(?:\.\d+)?\b)|(?<keyword>\b(?:${KEYWORDS.replaceAll(" ", "|")})\b)|(?<call>\b[a-z_]\w*(?=\())`,
  "gi",
);
/** The first word of a line or after a pipe; `$(…)` may be part of it. */
const COMMAND = String.raw`(?<=^|\|\s+)(?:\$\([^)]*\)|[^\s=$])+(?=\s)`;
const SHELL = new RegExp(
  String.raw`"(?<sql>[^"]*)"|(?<command>${COMMAND})|(?<variable>\$\([^)]*\)|\b[A-Z_]+(?==))|(?<option>(?<=\s)--?[a-zA-Z][\w-]*)`,
  "gm",
);

export const escaped = (text: string) => text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

/** Part of a snippet, of a kind if the grammar names it. */
type Piece = { readonly text: string; readonly kind?: string };

/** `text` cut into pieces, each of the grammar's named groups one of its own. */
function* pieces(text: string, grammar: RegExp): Generator<Piece> {
  let end = 0;
  for (const match of text.matchAll(grammar)) {
    const [kind] = Object.entries(match.groups ?? {}).find(([, found]) => found !== undefined) ?? [];
    yield { text: text.slice(end, match.index) };
    yield { text: match[0], kind };
    end = match.index + match[0].length;
  }
  yield { text: text.slice(end) };
}

const pieceHtml = ({ text, kind }: Piece): string => (kind ? `<span class="hl-${kind}">${escaped(text)}</span>` : escaped(text));

export const sqlPieces = (sql: string): readonly Piece[] => [...pieces(sql, SQL)];

/** `sql` as HTML that reads the same. */
export const sqlHtml = (sql: string): string => sqlPieces(sql).map(pieceHtml).join("");

/** Shell commands, with the SQL in their double quotes painted as SQL. */
export const shellHtml = (commands: string): string =>
  [...pieces(commands, SHELL)].map((piece) => (piece.kind === "sql" ? `"${sqlHtml(piece.text.slice(1, -1))}"` : pieceHtml(piece))).join("");
