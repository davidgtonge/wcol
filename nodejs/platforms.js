/**
 * The npm package that holds the add-on for each system WCOL runs on, by Node.js's
 * `process.platform` and `process.arch`.
 * @type {Readonly<Record<string, string>>}
 */
const PACKAGES = {
  'linux-x64': 'wcol-linux-x64-gnu',
  'linux-arm64': 'wcol-linux-arm64-gnu',
  'darwin-arm64': 'wcol-darwin-arm64',
  'win32-x64': 'wcol-win32-x64-msvc',
};

export const PLATFORMS = Object.keys(PACKAGES);

export const packageOf = (/** @type {string} */ platform) => PACKAGES[platform];
