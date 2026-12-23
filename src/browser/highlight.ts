/** SQL and shell snippets as HTML, for the site's pages as they are built and for the playground's SQL box. */

const KEYWORDS =
  "SELECT DISTINCT FROM WHERE GROUP HAVING ORDER BY LIMIT OFFSET WITH AS AND OR NOT IN EXISTS BETWEEN LIKE IS NULL CASE WHEN THEN ELSE END ASC DESC OVER PARTITION ROWS RANGE PRECEDING FOLLOWING UNBOUNDED CURRENT ROW JOIN INNER LEFT ON USING UNION ALL INTERSECT EXCEPT DATE TIMESTAMP INTERVAL TRUE FALSE";

/** A group's name is its token's class, `hl-<name>`. */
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

/** `text` as HTML that reads the same, each of the grammar's named groups in a span of its own. */
function paint(text: string, grammar: RegExp): string {
  let html = "";
  let end = 0;
  for (const match of text.matchAll(grammar)) {
    const [name, token] = Object.entries(match.groups ?? {}).find(([, found]) => found !== undefined) ?? [];
    html += escaped(text.slice(end, match.index));
    if (name === "sql" && token !== undefined) html += `"${sqlHtml(token)}"`;
    else html += name ? `<span class="hl-${name}">${escaped(match[0])}</span>` : escaped(match[0]);
    end = match.index + match[0].length;
  }
  return html + escaped(text.slice(end));
}

export const sqlHtml = (sql: string): string => paint(sql, SQL);

/** Shell commands, with the SQL in their double quotes painted as SQL. */
export const shellHtml = (commands: string): string => paint(commands, SHELL);
