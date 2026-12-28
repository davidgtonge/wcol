/**
 * The crates that go to crates.io, made ready for `cargo package` and `cargo publish`
 * (`RELEASING.md`): those of `rust/` that do not say `publish = false`. In the tree they are built
 * on each other by path, without versions, as a release's tag alone names its version.
 *
 *   node scripts/crates.ts stage 0.3.0         # changes rust/, so in a checkout of its own
 *   node scripts/crates.ts list                # as cargo's arguments: -p wcol-data -p ...
 *   node scripts/crates.ts unpublished 0.3.0   # the same, but for those that crates.io has
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

/** The crate `wcol`'s name on crates.io, where `wcol` is another project's. Its library is `wcol`
 * there too, so that a program says `use wcol::` whatever this is. */
const MAIN = "wcol-engine";

/** The crates that programs are to use. The rest are there because these are built on them. */
const PUBLIC: ReadonlySet<string> = new Set(["wcol", "wcol-arrow", "wcol-datafusion"]);

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const rust = path.join(root, "rust");
const manifestOf = (folder: string): string => path.join(rust, folder, "Cargo.toml");
const read = (file: string): string => fs.readFileSync(file, "utf8");

/** Each crate's folder in `rust/`, which is its name in the tree. */
const folders = fs.readdirSync(rust).filter((folder) => fs.existsSync(manifestOf(folder)));
const published = folders.filter((folder) => !/^publish = false$/m.test(read(manifestOf(folder))));

const nameOf = (folder: string): string => (folder === "wcol" ? MAIN : folder);

/** `text` with `from` made `to`, once. It must be there. */
function replaced(text: string, from: string, to: string): string {
  if (!text.includes(from)) throw new Error(`no ${JSON.stringify(from)} to replace`);
  return text.replace(from, () => to);
}

/** `manifest` with exactly `version` asked of our crates that it is built on. Those of its tests
 * stay without one: cargo leaves them out of the package, where the tests are not either. */
const pinned = (manifest: string, version: string): string =>
  manifest
    .split(/^(?=\[)/m)
    .map((table) =>
      /^\[(?:target\..*\.)?dependencies\]/.test(table) ? table.replace(/^wcol\S* = \{ /gm, `$&version = "=${version}", `) : table,
    )
    .join("");

function released(folder: string, manifest: string, version: string): string {
  let made = replaced(pinned(manifest, version), `name = "${folder}"`, `name = "${nameOf(folder)}"`);
  made = replaced(made, '\nversion = "0.1.0"\n', `\nversion = "${version}"\n`);
  if (!PUBLIC.has(folder)) made = replaced(made, '\ndescription = "', '\ndescription = "Internal to WCOL, with no promises. ');
  // It joins the others' workspace, so that one command of cargo's takes them all, in order.
  return folder === "wcol-datafusion" ? replaced(made, "\n[workspace]\n", "\n") : made;
}

const internalReadme = (folder: string): string => `# ${folder}

A part of [WCOL](https://wcol.dev), a query engine. It is on crates.io only because other crates of
WCOL's are built on it: **it promises nothing**, and any release may change or remove all that is in
it. Programs use one of these:

- [\`wcol-datafusion\`](https://crates.io/crates/wcol-datafusion) makes DataFusion's queries faster.
- [\`${MAIN}\`](https://crates.io/crates/${MAIN}) is the engine by itself.
`;

function stage(version: string): void {
  if (!/^\d+\.\d+\.\d+$/.test(version)) throw new Error(`not a version: ${version}`);
  for (const folder of folders) {
    const named = read(manifestOf(folder)).replace(/^wcol = \{ /gm, `wcol = { package = "${MAIN}", `);
    const isPublished = published.includes(folder);
    fs.writeFileSync(manifestOf(folder), isPublished ? released(folder, named, version) : named);
    if (!isPublished) continue;
    fs.copyFileSync(path.join(root, "LICENSE"), path.join(rust, folder, "LICENSE"));
    if (!PUBLIC.has(folder)) fs.writeFileSync(path.join(rust, folder, "README.md"), internalReadme(folder));
  }
  const workspace = path.join(rust, "Cargo.toml");
  fs.writeFileSync(workspace, replaced(read(workspace), "members = [\n", 'members = [\n  "wcol-datafusion",\n'));
}

/** Whether crates.io has `name` at `version`, by the index that cargo reads. */
async function isOnCratesIo(name: string, version: string): Promise<boolean> {
  const answer = await fetch(`https://index.crates.io/${name.slice(0, 2)}/${name.slice(2, 4)}/${name}`);
  if (answer.status === 404) return false;
  if (!answer.ok) throw new Error(`crates.io's index answers ${answer.status} for ${name}`);
  return (await answer.text()).includes(`"vers":"${version}"`);
}

const print = (names: readonly string[]): void => console.log(names.map((name) => `-p ${name}`).join(" "));

const names = published.map(nameOf);
const [command = "", version = ""] = process.argv.slice(2);
switch (command) {
  case "stage":
    stage(version);
    break;
  case "list":
    print(names);
    break;
  case "unpublished": {
    const missing: string[] = [];
    for (const name of names) if (!(await isOnCratesIo(name, version))) missing.push(name);
    print(missing);
    break;
  }
  default:
    throw new Error("usage: crates.ts stage <version> | list | unpublished <version>");
}
