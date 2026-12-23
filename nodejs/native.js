import { createRequire } from 'node:module';
import { WcolError } from './error.js';
import { PLATFORMS, packageOf } from './platforms.js';

/**
 * The add-on (`rust/wcol-nodejs`), whose events `events.js` reads.
 * @typedef {object} Addon
 * @property {(request: string, on: (...event: any[]) => void) => object} start
 * @property {(query: object) => void} grant
 * @property {(query: object) => void} stop
 * @property {(on: () => void) => void} giveBack
 */

const unsupported = (/** @type {string} */ why, /** @type {unknown} */ cause) =>
  new WcolError('WCOL_UNSUPPORTED_PLATFORM', why, { cause });

/** Why the add-on for `platform` did not load, from `cause`, what `require` threw. */
function whyNot(/** @type {string} */ platform, /** @type {any} */ cause) {
  if (cause.code === 'MODULE_NOT_FOUND') {
    const why =
      `${packageOf(platform)} is not installed. npm installs it beside wcol, as an optional ` +
      'dependency: install again on this machine, without --omit=optional.';
    return unsupported(why, cause);
  }
  const report = /** @type {any} */ (process.report?.getReport());
  if (process.platform === 'linux' && !report?.header.glibcVersionRuntime) {
    const why =
      'WCOL needs glibc, which Alpine and other musl systems do not have. ' +
      'A Debian image such as node:24-slim has it.';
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
  let addon;
  try {
    addon = createRequire(import.meta.url)(packageOf(platform));
  } catch (cause) {
    throw whyNot(platform, cause);
  }
  // It looks at the CPU before it runs anything, and exports nothing where it cannot run.
  if (!addon.start) {
    const why = 'WCOL needs a CPU with AVX2, BMI2 and FMA: Intel since 2013, AMD since 2015.';
    throw unsupported(why, undefined);
  }
  return addon;
}

export const addon = load();
