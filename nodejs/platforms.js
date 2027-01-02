/** What npm calls the package that holds the add-on for `platform`. */
export const packageOf = (/** @type {string} */ platform) => `@wcol/${platform}`;

/**
 * Where WCOL runs: Node.js's `process.platform` and `process.arch`, and then `musl` on a Linux that
 * has that C library in place of glibc, as Alpine does.
 */
export const PLATFORMS = [
  'linux-x64',
  'linux-arm64',
  'linux-x64-musl',
  'linux-arm64-musl',
  'darwin-arm64',
  'darwin-x64',
  'win32-x64',
];

/**
 * What tells the C library in Node.js's report on a process: glibc's version, where it has that,
 * and the paths of the libraries that are loaded, of which musl is one.
 * @typedef {{ header?: { glibcVersionRuntime?: string }, sharedObjects?: string[] }} Report
 */

/**
 * A process's platform, as `PLATFORMS` would name it. `undefined` on a Linux whose `report` names
 * neither C library.
 * @param {{ platform: string, arch: string }} process
 * @param {() => Report} report asked for on Linux alone
 */
export function platformOf({ platform, arch }, report) {
  const name = `${platform}-${arch}`;
  if (platform !== 'linux') return name;
  const { header, sharedObjects = [] } = report();
  if (header?.glibcVersionRuntime !== undefined) return name;
  return sharedObjects.some((path) => /\/(ld-musl|libc\.musl)-/.test(path)) ? `${name}-musl` : undefined;
}

/** @returns {Report} */
function ownReport() {
  // Node.js has had `excludeNetwork` since 22.12, and its types do not.
  const report = /** @type {NodeJS.ProcessReport & { excludeNetwork: boolean }} */ (process.report);
  // It would look up the name of every open socket's address, waiting for each.
  const { excludeNetwork } = report;
  report.excludeNetwork = true;
  const own = report.getReport();
  report.excludeNetwork = excludeNetwork;
  return own;
}

/** This process's platform. */
export const thisPlatform = () => platformOf(process, ownReport);
