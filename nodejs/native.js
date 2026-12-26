import { createRequire } from 'node:module';
import { WcolError } from './error.js';
import { PLATFORMS, packageOf } from './platforms.js';

/**
 * One of the three arguments a batch has for each column (`column` of
 * `rust/wcol-nodejs/src/values.rs`): its NULLs, its values, and where each value of a text ends.
 * @typedef {ArrayBuffer | string | undefined} Part
 *
 * What a query says of its answer (`rust/wcol-nodejs/src/run.rs`): its columns as JSON, once and
 * before any batch, and each batch's count of rows with its columns' parts.
 * @typedef {['columns', described: string] | ['batch', rows: number, ...parts: Part[]]} Answered
 *
 * Each call of the function a query is started with: the last says that it ended, or why not.
 * @typedef {Answered | ['ended'] | ['failed', code: WcolError['code'], message: string]} Event
 *
 * The add-on (`rust/wcol-nodejs`): its queries are for `events.js`, its command for `cli.js`.
 * @typedef {object} Addon
 * @property {(tables: string) => object} connect
 * @property {(connection: object) => void} close
 * @property {(connection: object, request: string, on: (...event: Event) => void) => object} start
 * @property {(query: object) => void} grant
 * @property {(query: object) => void} stop
 * @property {(on: () => void) => void} giveBack
 * @property {(args: string) => number} command
 */

const unsupported = (/** @type {string} */ why, /** @type {unknown} */ cause) =>
  new WcolError('WCOL_UNSUPPORTED_PLATFORM', why, { cause });

/** Whether the C library is glibc, by Node.js's report on this process. */
function hasGlibc() {
  // Node.js has had `excludeNetwork` since 22.12, and its types do not.
  const report = /** @type {NodeJS.ProcessReport & { excludeNetwork: boolean }} */ (process.report);
  // It would look up the name of every open socket's address, waiting for each.
  const { excludeNetwork } = report;
  report.excludeNetwork = true;
  /** @type {{ header?: { glibcVersionRuntime?: string } }} */
  const { header } = report.getReport();
  report.excludeNetwork = excludeNetwork;
  return header?.glibcVersionRuntime !== undefined;
}

/** Why the add-on for `platform` did not load, from `cause`, what `require` threw. */
function whyNot(/** @type {string} */ platform, /** @type {unknown} */ cause) {
  if (!(cause instanceof Error)) return unsupported(`WCOL did not load: ${cause}`, cause);
  if ('code' in cause && cause.code === 'MODULE_NOT_FOUND') {
    const why =
      `${packageOf(platform)} is not installed. npm installs it beside @wcol/node, as an ` +
      'optional dependency: install again on this machine, without --omit=optional.';
    return unsupported(why, cause);
  }
  return unsupported(`WCOL did not load: ${cause.message}`, cause);
}

/** @returns {Addon} */
function load() {
  const platform = `${process.platform}-${process.arch}`;
  if (!PLATFORMS.includes(platform)) {
    const runs = 'WCOL runs on Linux x64 and arm64, macOS arm64 and Windows x64';
    throw unsupported(`${runs}, not on ${platform}.`, undefined);
  }
  // Asked first, as npm installs no add-on there, and arm64's loads there though it is untested.
  if (process.platform === 'linux' && !hasGlibc()) {
    const why =
      'WCOL needs glibc, which Alpine and other musl systems do not have. ' +
      'A Debian image such as node:24-slim has it.';
    throw unsupported(why, undefined);
  }
  /** @type {unknown} */
  let loaded;
  try {
    loaded = createRequire(import.meta.url)(packageOf(platform));
  } catch (cause) {
    throw whyNot(platform, cause);
  }
  // It looks at the CPU before it runs anything, and exports nothing where it cannot run.
  const addon = /** @type {Addon | {}} */ (loaded);
  if (!('start' in addon)) {
    const why = 'WCOL needs a CPU with AVX2, BMI2 and FMA: Intel since 2013, AMD since 2015.';
    throw unsupported(why, undefined);
  }
  return addon;
}

export const addon = load();
