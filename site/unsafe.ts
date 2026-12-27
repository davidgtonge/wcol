/** The Security page's table of `unsafe` Rust, counted in the source as the site is built. */

import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { MAIN } from "./pages.ts";

const RUST = path.join(import.meta.dirname, "../rust");

type Use = { readonly what: string; readonly why: string; readonly files: readonly string[] };

/** Every file with `unsafe` in what WCOL ships. One that is not here fails the build, so none is added unseen. */
const USES: readonly Use[] = [
  {
    what: "Calls from JavaScript into WebAssembly",
    why: "JavaScript can only pass numbers, so data arrives as an address and a length, which Rust cannot check",
    files: [
      "wcol-exec/src/ffi/pool.rs",
      "wcol-exec/src/ffi/pool/resident.rs",
      "wcol-exec/src/ffi/memory.rs",
      "wcol-exec/src/ffi/kmeans.rs",
      "wcol-exec/src/ffi/json.rs",
      "wcol-plan/src/plan/host_ffi.rs",
    ],
  },
  {
    what: "Calls to mimalloc",
    why: "It is written in C. Most of these only count memory, in the benchmark build",
    files: ["wcol-host/src/alloc_track.rs"],
  },
  { what: "Calls to zstd", why: "It is written in C, and unpacks ZSTD pages", files: ["wcol-parquet/src/codec/zstd.rs"] },
  {
    what: "Questions to the operating system",
    why: "How much memory the machine has, and how much WCOL has used",
    files: ["wcol-host/src/usable_memory.rs", "wcol-host/src/usage.rs"],
  },
  {
    what: "Signals such as Ctrl-C",
    why: "If you stop the command while it writes a file, it first removes the unfinished part",
    files: ["wcol/src/command/ending.rs"],
  },
  {
    what: "File names that are not text",
    why: "Cuts a list of names at its commas, whatever bytes the names have. Only the command has this",
    files: ["wcol/src/command/args.rs"],
  },
  {
    what: "A server's background queries",
    why: "Asks Linux to run a long query at low priority on half the cores, so that short ones do not wait. Only WCOL's server has this",
    files: ["wcol-server/src/background.rs"],
  },
  {
    what: "The signal that stops a container",
    why: "Linux drops it unless the program says what to do. Only WCOL's server has this",
    files: ["wcol-server/src/main.rs"],
  },
  {
    what: "How many files the server may open",
    why: "Each connection is one. Asks the system for its limit, in a struct of WCOL's own, and raises it. Only WCOL's server has this",
    files: ["wcol-server/src/open_files.rs"],
  },
  {
    what: "Calls to and from Node.js",
    why: "Its interface is C. Only the Node.js package has these",
    files: ["wcol-nodejs/src/napi.rs"],
  },
  {
    what: "Calls to and from Python",
    why: "Its interface is C. Only the Python package has these, and those in PyO3, the library it uses",
    files: ["wcol-python/src/lib.rs", "wcol-python/src/failure.rs"],
  },
  {
    what: "Waiting before a copy of the process is made",
    why: "If a Python program forks while WCOL gives memory back, the copy could never give back its own. Only the Python package has this",
    files: ["wcol-python/src/rest.rs"],
  },
  {
    what: "Questions to the processor",
    why: "Whether it has the instructions WCOL is built for. Only the Node.js and Python packages ask",
    files: ["wcol/src/package.rs"],
  },
  {
    what: "Arrow tables and answers",
    why: "Arrow's own interface between libraries is C: addresses of a table's columns, and a function that frees them. Only the Python package uses this, and Rust programs that ask for Arrow",
    files: ["wcol/src/arrow_c.rs", "wcol/src/arrow_c/reader.rs", "wcol/src/arrow_c/table.rs", "wcol/src/arrow_c/writer.rs", "wcol-arrow/src/lib.rs"],
  },
  {
    what: "Temporary files",
    why: "Lends a block of memory to another thread while it is written or read",
    files: ["wcol-host/src/run_native/spill.rs"],
  },
  {
    what: "Buffers that start as zeros",
    why: "Takes zeroed memory from the system, rather than writing the zeros",
    files: ["wcol-parquet/src/alloc.rs"],
  },
  {
    what: "Hints to the processor",
    why: "Asks for memory before it is needed. A hint cannot read or change data",
    files: ["wcol-aggregate/src/table/index.rs"],
  },
];

/** Compiled only for tests, or for measuring WCOL. */
const NOT_SHIPPED = /(^|\/)(tests|testutil|native_bench)\.rs$|\/tests\//;

/** How often shipped code says `unsafe`, for each file that does. A file's test module is its last item. */
export function unsafeCounts(): ReadonlyMap<string, number> {
  const files = readdirSync(RUST, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && entry.name.startsWith("wcol"))
    .flatMap(({ name }) => readdirSync(path.join(RUST, name, "src"), { recursive: true, encoding: "utf8" }).map((file) => path.posix.join(name, "src", ...file.split(path.sep))))
    .filter((file) => file.endsWith(".rs") && !NOT_SHIPPED.test(file));
  const counts = files.map((file) => {
    const [shipped] = readFileSync(path.join(RUST, file), "utf8").split(/^#\[cfg\((?:all\()?test\b.*\n(?:#.*\n)*(?:pub\S* )?mod \w+ \{/m);
    return [file, shipped!.replace(/\/\/.*/g, "").match(/\bunsafe\b/g)?.length ?? 0] as const;
  });
  return new Map(counts.filter(([, count]) => count > 0));
}

export function unsafeTable(): string {
  const counts = unsafeCounts();
  const explained = new Set(USES.flatMap(({ files }) => files));
  for (const file of counts.keys()) {
    if (!explained.has(file)) throw new Error(`rust/${file} uses unsafe: say why in site/unsafe.ts`);
  }
  const rows = USES.map(({ what, why, files }) => {
    const total = files.reduce((sum, file) => {
      const count = counts.get(file);
      if (count === undefined) throw new Error(`rust/${file} no longer uses unsafe: take it out of site/unsafe.ts`);
      return sum + count;
    }, 0);
    const links = files.map((file) => `<a href="${MAIN}/rust/${file}">${path.posix.basename(file)}</a>`).join(", ");
    return `<tr><th scope="row">${what}<small>${why}. In ${links}</small></th><td>${total}</td></tr>`;
  });
  return `<table class="counts">
<thead><tr><td></td><th scope="col">Uses</th></tr></thead>
<tbody>
${rows.join("\n")}
</tbody>
</table>`;
}
