/** The Security page. Its table of dependencies is read from Cargo.lock as the site is built. */

import { execFileSync } from "node:child_process";
import path from "node:path";
import { GITHUB, MAIN, snippet } from "./pages.ts";
import { unsafeTable } from "./unsafe.ts";

const RUST = path.join(import.meta.dirname, "../rust");

/** What each crate does here. A crate with no entry stops the build, so none is added unseen. */
const USES: Readonly<Record<string, string>> = {
  adler2: "Checks zlib data, for miniz_oxide",
  ahash: "Hashes keys, for arrow-array",
  "arrow-array": "Holds an answer's columns as Arrow, for the Python package and for Rust programs that ask for its types",
  "arrow-buffer": "Memory that Arrow columns share, for arrow-array",
  "arrow-cmp": "Compares Arrow columns, for arrow-select",
  "arrow-data": "What an Arrow column is made of, for arrow-array",
  "arrow-ipc": "Writes an answer as an Arrow stream, in the Node.js package",
  "arrow-schema": "Names and types of Arrow columns",
  "arrow-select": "Picks rows of Arrow columns, for arrow-ipc",
  base64: "Writes the user name of a proxy, for ureq, which WCOL gives none",
  bitflags: "Sets of options, for arrow-schema",
  bytes: "Shares memory, for arrow-buffer and http",
  "cfg-if": "Picks code for each platform, for dlmalloc and libloading",
  chrono: "Turns dates and times into Python's, and is part of arrow-array",
  "compact-parquet-thrift": "Reads Parquet's metadata. Written by WCOL's author",
  "core-foundation-sys": "Calls macOS, for iana-time-zone",
  cty: "C's types, for mimalloc",
  dlmalloc: "Allocates memory in WebAssembly and in the container",
  flatbuffers: "Writes the headers of an Arrow stream, for arrow-ipc",
  form_urlencoded: "Reads a URL's query, for url",
  getrandom: "Random numbers, for ahash and ring",
  half: "16-bit numbers, for arrow-array",
  hashbrown: "Hash tables, for arrow-array",
  http: "What a request and its answer are made of, for ureq",
  httparse: "Reads HTTP, for ureq and in the container",
  "iana-time-zone": "Finds the system's time zone, for chrono",
  idna: "Checks host names, for url",
  idna_adapter: "Checks host names, for idna",
  itoa: "Writes integers as text, for serde_json and http",
  libc: "Asks the system about memory and CPU time",
  libloading: "Finds Node.js's functions, in the Node.js package",
  libm: "Mathematical functions, for num-traits",
  "libmimalloc-sys": "mimalloc itself, which is C",
  log: "Takes messages from ureq and rustls, which WCOL does not read",
  lz4_flex: "Compresses groups that spill",
  memchr: "Searches text",
  mimalloc: "Allocates memory",
  miniz_oxide: "Decompresses GZIP pages and Iceberg metadata",
  "napi-sys": "Calls Node.js, in the Node.js package",
  "num-bigint": "Arithmetic on large integers, for arrow-buffer",
  "num-complex": "Complex numbers, for arrow-array",
  "num-integer": "Arithmetic on integers, for arrow-array",
  "num-traits": "What kinds of number have in common, for arrow-array",
  once_cell: "Makes a value once, for PyO3, ureq and rustls",
  "percent-encoding": "Writes characters that a URL cannot have, for url",
  pyo3: "Calls Python, in the Python package",
  "pyo3-ffi": "Python's functions as C has them, for PyO3",
  "regex-automata": "Runs regular expressions",
  "regex-syntax": "Parses regular expressions",
  ring: "Encrypts connections, for rustls, and signs requests to S3",
  "rustc-hash": "Hashes the values in a filter's list",
  rustls: "Makes secure connections, to files at URLs and in S3",
  "rustls-pki-types": "What a certificate is made of, for rustls",
  "rustls-webpki": "Checks servers' certificates, for rustls",
  serde: "Reads what the Node.js package is asked",
  serde_core: "What serde_json is built on",
  serde_json: "Reads and writes JSON",
  simdutf8: "Checks that text in an Arrow answer is UTF-8",
  smallvec: "Short lists, for idna",
  subtle: "Compares secrets in constant time, for rustls",
  untrusted: "Reads bytes from outside with care, for ring",
  ureq: "Sends HTTP requests, for files at URLs and in S3",
  "ureq-proto": "Writes HTTP requests and reads their answers, for ureq",
  url: "Reads URLs",
  "utf8-zero": "Reads text as it comes, for ureq",
  utf8_iter: "Reads text one character at a time, for idna",
  utf_types: "Reads text one character at a time, for url",
  "webpki-roots": "The certificate authorities that Mozilla trusts, for rustls",
  "windows-link": "Finds Windows' functions, for libloading",
  "windows-sys": "Calls Windows, for ring",
  "windows-targets": "Finds Windows' functions, for windows-sys",
  windows_x86_64_msvc: "Finds Windows' functions, for windows-targets",
  "xxhash-rust": "Hashes group keys and distinct values",
  zerocopy: "Reads numbers from bytes, for half",
  zeroize: "Clears secrets from memory, for rustls",
  zmij: "Writes decimals as text, for serde_json",
  "zstd-sys": "Reads ZSTD pages with Facebook's zstd, which is C",
};

type Crate = { readonly name: string; readonly version: string; readonly licence: string; readonly source: string };

/** The crates from outside this repository inside a build. Macros run only in the compiler, so they are left out. */
function crates(...build: readonly string[]): readonly Crate[] {
  const tree = execFileSync("cargo", ["tree", "--locked", "--edges=normal,no-proc-macro", "--prefix=none", "--no-dedupe", "--format={p}|{l}|{r}", ...build], { cwd: RUST, encoding: "utf8" });
  return [...new Set(tree.split("\n"))]
    .filter((line) => line !== "" && !line.includes(`(${RUST}`))
    .map((line) => {
      const [crate, licence, source] = line.split("|");
      const [name, version] = crate!.split(" ");
      return { name: name!, version: version!.slice(1), licence: licence!, source: source! };
    });
}

const RELEASED = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "aarch64-apple-darwin", "x86_64-pc-windows-msvc"];

function dependencyTable(): string {
  const machine = crates("--package=wcol", "--package=wcol-nodejs", "--package=wcol-python", ...RELEASED.map((target) => `--target=${target}`));
  const browser = crates("--package=wcol-node-wasm", "--package=wcol-coordinator-wasm", "--target=wasm32-unknown-unknown");
  const container = crates("--package=wcol-reducer-server", "--target=x86_64-unknown-linux-musl");
  const hosts = [machine, browser, [...browser, ...container]].map((host) => new Set(host.map(({ name }) => name)));
  const all = new Map([...machine, ...browser, ...container].map((crate) => [`${crate.name} ${crate.version}`, crate]));
  const rows = [...all.values()]
    .sort((a, b) => a.name.localeCompare(b.name))
    .map(({ name, version, licence, source }) => {
      const use = USES[name];
      if (use === undefined) throw new Error(`${name} is a new dependency: say what it does in site/security.ts`);
      const cells = hosts.map((host) => (host.has(name) ? `<td class="yes">Yes</td>` : `<td class="no">No</td>`));
      return `<tr><th scope="row"><a href="${source}">${name}</a> ${version}<small>${use}. ${licence}</small></th>${cells.join("")}</tr>`;
    });
  return `<table class="features">
<thead><tr><td></td><th scope="col">Your machine</th><th scope="col">Browser</th><th scope="col">Cloudflare</th></tr></thead>
<tbody>
${rows.join("\n")}
</tbody>
</table>`;
}

export function security(): string {
  return `<h1>Security</h1>

<h2>Your data</h2>
<ul>
<li><strong>On your machine,</strong> the <code>wcol</code> command makes no network connections unless you name a file <a href="/docs/command/#files-in-s3-and-at-urls">in S3 or at a URL</a>. Then it connects to that server, and to one that it redirects to. Your AWS secret key signs requests to S3 and is never sent. The Node.js and Python packages read only files on the machine, as a program may be given their names by other people, unless the program asks for files in S3, or in Node.js at URLs too. WCOL reads the files you name and never changes them. Some queries write temporary files, which hold your data unencrypted and are deleted when the query ends, even if it crashes.</li>
<li><strong>In the browser,</strong> a file you open stays on your computer. If you enter a URL, your browser fetches the file straight from that server.</li>
<li><strong>On Cloudflare,</strong> WCOL runs in your own account and reads from your own R2 storage.</li>
</ul>

<h2 id="verify">Verify a download</h2>
<p>Releases after v0.1.3 carry a signed record of the commit and workflow that built each archive. Check one with the <a href="https://cli.github.com/">GitHub CLI</a> before you unpack it:</p>
${snippet(`gh attestation verify wcol-linux-x86_64.tar.gz \\
  --repo davidgtonge/wcol \\
  --signer-workflow davidgtonge/wcol/.github/workflows/release.yml`)}
<p>This shows that GitHub built the file from WCOL's public code, and that nobody has changed it since. It does not show that the code is free of bugs.</p>

<h2 id="dependencies">Dependencies</h2>
<p>These are all the outside Rust libraries that WCOL includes, with their licences. The browser build has no JavaScript libraries.</p>
${dependencyTable()}
<p>The versions are those in <a href="${MAIN}/rust/Cargo.lock">Cargo.lock</a> when this page was built. Each release has its own list, with the full licences, in the <code>THIRD-PARTY-LICENSES</code> file in its archive. Tools that only build or test WCOL are not listed.</p>

<h2 id="unsafe">Unsafe Rust</h2>
<p>Rust checks that a program uses memory correctly. Code marked <code>unsafe</code> does something the compiler cannot check, so its author has to get it right. These are all the places WCOL uses it:</p>
${unsafeTable()}
<p>Code that only tests or benchmarks WCOL is not counted, except where the table says so. Some of the libraries above have <code>unsafe</code> code of their own.</p>

<h3>The WebAssembly calls</h3>
<p>Most of the uses are these. They are many small functions that do the same thing: take a number from JavaScript and turn it back into data.</p>
<ul>
<li><strong>What Rust checks:</strong> when JavaScript fills or empties one of WCOL's own buffers, Rust checks which buffer it is and how many bytes it holds. A wrong number gives an error.</li>
<li><strong>What it trusts:</strong> the addresses themselves. Only WCOL's own JavaScript passes them, never your query or your file. A mistake there could crash a query or give a wrong answer.</li>
<li><strong>What contains a mistake:</strong> WebAssembly can only reach its own memory, not the rest of the page or your computer. In the browser each query starts with fresh memory, and on Cloudflare each attempt at a job does.</li>
</ul>

<h2>What to know</h2>
<ul>
<li>WCOL is young, and nobody outside the project has audited it.</li>
<li>mimalloc and zstd are written in C, which has none of Rust's checks. WCOL's <code>unsafe</code> code is <a href="#unsafe">listed above</a>. We do not yet run Miri, which finds mistakes in such code, or fuzz tests.</li>
<li>The <code>wcol</code> command does not isolate itself from your system. Take care with Parquet files from people you do not trust. The playground runs inside your browser's sandbox.</li>
</ul>

<h2>Report a vulnerability</h2>
<p><a href="${GITHUB}/security/advisories/new">Report it privately on GitHub</a>, not in a public issue. Fixes go into the next release.</p>`;
}
