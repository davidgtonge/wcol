/** What npm calls the package that holds the add-on for `platform`. */
export const packageOf = (/** @type {string} */ platform) => `@wcol/${platform}`;

/** Where WCOL runs: Node.js's `process.platform` and `process.arch`. */
export const PLATFORMS = ['linux-x64', 'linux-arm64', 'darwin-arm64', 'win32-x64'];
