import { createRequire } from 'node:module';
import { WcolError } from './error.js';
import { PLATFORMS, packageOf, thisPlatform } from './platforms.js';

/**
 * One of the three arguments a batch has for each column (`column` of
 * `rust/wcol-nodejs/src/values.rs`): its NULLs, its values, and where each value of a text ends.
 * Of an answer as Arrow, the one that a batch has: the next bytes of the stream.
 * @typedef {ArrayBuffer | string | undefined} Part
 *
 * What a query says of its answer (`rust/wcol-nodejs/src/run.rs`): its columns as JSON, once and
 * before any batch, unless it is Arrow, and each batch's count of rows with its parts.
 * @typedef {['columns', described: string] | ['batch', ...Taken]} Answered
 * @typedef {[rows: number, ...parts: Part[]]} Taken
 *
 * Each call of the function a query is started with: its columns, that there is a batch to take,
 * and last that it ended, or why not.
 * @typedef {['columns', described: string] | ['batch'] | ['ended'] | ['failed', code: WcolError['code'], message: string]} Event
 *
 * The add-on (`rust/wcol-nodejs`): its queries are for `events.js`, its command for `cli.js`.
 * @typedef {object} Addon
 * @property {(tables: string, remote: string) => object} connect
 * @property {(connection: object) => void} close
 * @property {(connection: object, request: string, on: (...event: Event) => void) => object} start
 * @property {(query: object) => Taken} take
 * @property {(query: object) => void} stop
 * @property {(on: () => void) => void} giveBack
 * @property {(args: string) => number} command
 */

const unsupported = (/** @type {string} */ why, /** @type {unknown} */ cause) =>
  new WcolError('WCOL_UNSUPPORTED_PLATFORM', why, { cause });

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
  const platform = thisPlatform();
  if (platform === undefined) {
    const why =
      'WCOL needs glibc or musl, and Node.js does not say that this system has either. ' +
      'An image such as node:24-slim or node:24-alpine has one.';
    throw unsupported(why, undefined);
  }
  if (!PLATFORMS.includes(platform)) {
    const runs = 'WCOL runs on Linux and macOS, each x64 and arm64, and on Windows x64';
    throw unsupported(`${runs}, not on ${platform}.`, undefined);
  }
  try {
    return /** @type {Addon} */ (createRequire(import.meta.url)(packageOf(platform)));
  } catch (cause) {
    throw whyNot(platform, cause);
  }
}

export const addon = load();
