/**
 * Production and test lines of the Rust workspace, counted the same way each time.
 *
 *   tsx scripts/loc.ts [rust-dir] [--files]
 *
 * A line counts if it holds code; blank lines and comments do not. Production is what a crate's
 * library and binaries compile outside `cfg(test)`. The module tree is walked from each target's
 * root, so a file declared under `#[cfg(test)]` is test code, with everything below it. So is an
 * item under `#[cfg(test)]` in a production file, and every file in `tests/`, `benches/` and
 * `examples/`. A file under `src/` that no root reaches is listed and not counted.
 *
 * `--files` prints each counted file as `production<TAB>test<TAB>path` instead of the totals.
 */
import fs from "node:fs";
import path from "node:path";
import { ROOT } from "./harness.ts";

type Lines = { readonly production: number; readonly test: number };

type ModDecl = {
  readonly name: string;
  readonly pathAttr: string | null;
  readonly test: boolean;
  /** The inline `mod x { .. }` blocks the declaration sits in, outermost first. */
  readonly inline: readonly string[];
};

type FileScan = { readonly lines: Lines; readonly mods: readonly ModDecl[] };

type Stripped = { readonly code: readonly string[]; readonly hasCode: readonly boolean[] };

const isIdent = (c: string | undefined) => c !== undefined && /[A-Za-z0-9_]/.test(c);
const STRING_OPEN = /^[bc]?(r?)(#*)"/;

/** Each line's code with comments removed and literal contents blanked, so brackets in a string
 *  or char never count, and whether the line holds code (a literal's contents do). */
function stripSource(text: string): Stripped {
  const code: string[] = [];
  const hasCode: boolean[] = [];
  let line = "";
  let held = false;
  const newline = () => {
    code.push(line);
    hasCode.push(held);
    line = "";
    held = false;
  };
  let i = 0;
  while (i < text.length) {
    const c = text.charAt(i);
    const open = isIdent(text[i - 1]) ? null : STRING_OPEN.exec(text.slice(i, i + 64));
    if (c === "\n") {
      newline();
      i += 1;
    } else if (text.startsWith("//", i)) {
      while (i < text.length && text[i] !== "\n") i += 1;
    } else if (text.startsWith("/*", i)) {
      let depth = 0;
      do {
        if (text.startsWith("/*", i)) {
          depth += 1;
          i += 2;
        } else if (text.startsWith("*/", i)) {
          depth -= 1;
          i += 2;
        } else {
          if (text[i] === "\n") newline();
          i += 1;
        }
      } while (depth > 0 && i < text.length);
    } else if (open !== null) {
      const raw = open[1] === "r";
      const close = `"${open[2]}`;
      line += '""';
      held = true;
      i += open[0].length;
      while (i < text.length && !text.startsWith(close, i)) {
        if (!raw && text[i] === "\\") i += 1;
        if (text[i] === "\n") {
          newline();
          held = true;
        }
        i += 1;
      }
      i += close.length;
    } else if (c === "'" && (text[i + 1] === "\\" || text[i + 2] === "'")) {
      // A char literal; anything else after a quote is a lifetime.
      i += text[i + 1] === "\\" ? 3 : 2;
      while (i < text.length && text[i] !== "'") i += 1;
      line += "' '";
      held = true;
      i += 1;
    } else {
      line += c;
      if (c.trim() !== "") held = true;
      i += 1;
    }
  }
  newline();
  return { code, hasCode };
}

const isCfgTest = (attr: string) =>
  /^#\[cfg\(\s*(test|all\(.*\btest\b.*\))\s*\)\]$/.test(attr) && !attr.includes("not(test)");
const MOD = /^(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*([;{])/;
const PATH_ATTR = /^#\[path\s*=\s*"([^"]+)"\]$/;
const bracketBalance = (s: string) => (s.match(/[[(]/g)?.length ?? 0) - (s.match(/[\])]/g)?.length ?? 0);

/** Lines and module declarations of one file; `test` makes the whole file test code. An item
 *  under `#[cfg(test)]` is test code up to its closing brace or its `;` at its own level. */
function scanFile(text: string, test: boolean): FileScan {
  const { code, hasCode } = stripSource(text);
  const raw = text.split("\n");
  const mods: ModDecl[] = [];
  const inline: { readonly name: string; readonly nest: number }[] = [];
  let nest = 0;
  let testItem: number | null = null; // nesting level of the `cfg(test)` item being read
  let attrs: string[] = [];
  let attrLines = 0;
  let attrOpen = 0;
  let pendingInline: string | null = null;
  let production = 0;
  let testLines = 0;
  code.forEach((stripped, index) => {
    if (!hasCode[index]) return;
    const line = stripped.trim();
    if (attrOpen > 0 || line.startsWith("#[")) {
      // Attribute lines go with the item they belong to.
      if (attrOpen > 0) attrs[attrs.length - 1] += line;
      else attrs.push((raw[index] ?? "").trim());
      attrOpen += bracketBalance(line);
      attrLines += 1;
      return;
    }
    if (testItem === null && attrs.some(isCfgTest)) testItem = nest;
    const inTest = test || testItem !== null;
    if (inTest) testLines += attrLines + 1;
    else production += attrLines + 1;
    const [, name, end] = MOD.exec(line) ?? [];
    if (name !== undefined && end === ";") {
      const pathAttr = attrs.map((a) => PATH_ATTR.exec(a)?.[1]).find((p) => p !== undefined) ?? null;
      mods.push({ name, pathAttr, test: inTest, inline: inline.map((m) => m.name) });
    } else if (name !== undefined) {
      pendingInline = name;
    }
    attrs = [];
    attrLines = 0;
    for (const c of line) {
      if (c === "{" || c === "(" || c === "[") {
        if (c === "{" && pendingInline !== null) {
          inline.push({ name: pendingInline, nest });
          pendingInline = null;
        }
        nest += 1;
      } else if (c === "}" || c === ")" || c === "]") {
        nest -= 1;
        if (c === "}" && inline.at(-1)?.nest === nest) inline.pop();
        if (testItem !== null && (nest < testItem || (c === "}" && nest === testItem))) testItem = null;
      } else if (c === ";" && testItem !== null && nest === testItem) {
        testItem = null;
      }
    }
  });
  return { lines: { production, test: testLines + attrLines }, mods };
}

const isModRs = (file: string) => ["mod.rs", "lib.rs", "main.rs"].includes(path.basename(file));

/** The file a `mod x;` loads: Rust's rules, with `#[path]` relative to the declaring file. */
function modFile(file: string, modRs: boolean, decl: ModDecl): string {
  const dir = path.dirname(file);
  const base = path.join(modRs ? dir : path.join(dir, path.basename(file, ".rs")), ...decl.inline);
  if (decl.pathAttr !== null) return path.join(decl.inline.length === 0 ? dir : base, decl.pathAttr);
  const found = [path.join(base, `${decl.name}.rs`), path.join(base, decl.name, "mod.rs")].find((p) => fs.existsSync(p));
  if (found === undefined) throw new Error(`${file}: no file for mod ${decl.name}`);
  return found;
}

function rsFiles(dir: string): string[] {
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) return rsFiles(full);
    return entry.name.endsWith(".rs") ? [full] : [];
  });
}

/** A crate's library and binary roots: Cargo's defaults and its `[[bin]]` paths. */
function productionRoots(crateDir: string): string[] {
  const manifest = fs.readFileSync(path.join(crateDir, "Cargo.toml"), "utf8");
  const binPaths = manifest
    .split(/^(?=\[)/m)
    .filter((section) => section.startsWith("[[bin]]"))
    .flatMap((section) => /^path\s*=\s*"([^"]+)"/m.exec(section)?.[1] ?? [])
    .map((p) => path.join(crateDir, p));
  const binDir = path.join(crateDir, "src", "bin");
  const defaultBins = fs.existsSync(binDir)
    ? fs.readdirSync(binDir, { withFileTypes: true }).map((e) => path.join(binDir, e.name, ...(e.isDirectory() ? ["main.rs"] : [])))
    : [];
  const candidates = [path.join(crateDir, "src", "lib.rs"), path.join(crateDir, "src", "main.rs"), ...defaultBins, ...binPaths];
  return [...new Set(candidates)].filter((p) => p.endsWith(".rs") && fs.existsSync(p));
}

/** Every `src/` file the roots reach, with its scan. A file reached both ways is production. */
function walkCrate(crateDir: string): Map<string, FileScan & { readonly test: boolean }> {
  const reached = new Map<string, FileScan & { readonly test: boolean }>();
  const visit = (file: string, modRs: boolean, test: boolean) => {
    const prior = reached.get(file);
    if (prior !== undefined && (prior.test === false || test)) return;
    const scan = scanFile(fs.readFileSync(file, "utf8"), test);
    reached.set(file, { ...scan, test });
    for (const decl of scan.mods) {
      const child = modFile(file, modRs, decl);
      // A `#[path]` file resolves its own modules as a mod.rs file does.
      visit(child, decl.pathAttr !== null || isModRs(child), decl.test);
    }
  };
  for (const root of productionRoots(crateDir)) visit(root, true, false);
  return reached;
}

type CrateCount = {
  readonly name: string;
  readonly lines: Lines;
  readonly files: ReadonlyMap<string, Lines>;
  readonly unreached: readonly string[];
};

function countCrate(crateDir: string): CrateCount {
  const reached = walkCrate(crateDir);
  const files = new Map<string, Lines>([...reached].map(([file, scan]) => [file, scan.lines]));
  for (const dir of ["tests", "benches", "examples"]) {
    for (const file of rsFiles(path.join(crateDir, dir))) {
      files.set(file, scanFile(fs.readFileSync(file, "utf8"), true).lines);
    }
  }
  const total = (key: keyof Lines) => [...files.values()].reduce((n, lines) => n + lines[key], 0);
  return {
    name: path.basename(crateDir),
    lines: { production: total("production"), test: total("test") },
    files,
    unreached: rsFiles(path.join(crateDir, "src")).filter((file) => !reached.has(file)),
  };
}

function main(): void {
  const args = process.argv.slice(2);
  const rustDir = path.resolve(args.find((a) => !a.startsWith("--")) ?? path.join(ROOT, "rust"));
  const crates = fs
    .readdirSync(rustDir, { withFileTypes: true })
    .filter((e) => e.isDirectory() && fs.existsSync(path.join(rustDir, e.name, "Cargo.toml")))
    .map((e) => countCrate(path.join(rustDir, e.name)))
    .sort((a, b) => b.lines.production - a.lines.production || a.name.localeCompare(b.name));
  if (args.includes("--files")) {
    for (const crate of crates) {
      for (const [file, lines] of [...crate.files].sort(([a], [b]) => a.localeCompare(b))) {
        console.log(`${lines.production}\t${lines.test}\t${path.relative(rustDir, file)}`);
      }
    }
    return;
  }
  const n = (x: number) => x.toLocaleString("en");
  const row = (name: string, l: Lines) => `${name.padEnd(24)}${n(l.production).padStart(11)}${n(l.test).padStart(10)}`;
  console.log(`${"crate".padEnd(24)}${"production".padStart(11)}${"tests".padStart(10)}`);
  for (const crate of crates) console.log(row(crate.name, crate.lines));
  const sum = (key: keyof Lines) => crates.reduce((total, crate) => total + crate.lines[key], 0);
  console.log(row("total", { production: sum("production"), test: sum("test") }));
  const unreached = crates.flatMap((crate) => crate.unreached.map((file) => path.relative(rustDir, file)));
  if (unreached.length > 0) console.log(`\nnot reached from any root, so not counted:\n  ${unreached.join("\n  ")}`);
}

main();
