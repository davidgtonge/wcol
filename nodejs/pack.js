// Makes the npm packages. Nothing here publishes.
//
//   node nodejs/pack.js addon <dir> [platform]   the add-on's package, from `cargo build --release
//                                                -p wcol-nodejs`, as a folder in <dir>
//   node nodejs/pack.js wcol <dir>               the `@wcol/node` package, as a folder in <dir>
//
// `npm run build:nodejs` builds the add-on into nodejs/node_modules, where the tests find it.

import { copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { packageOf, PLATFORMS, thisPlatform } from './platforms.js';

const here = import.meta.dirname;
const release = join(here, '../rust/target/release');
const manifest = JSON.parse(readFileSync(join(here, 'package.json'), 'utf8'));

/** What `cargo` calls the add-on on each system. */
const BUILT = {
  linux: 'libwcol_nodejs.so',
  darwin: 'libwcol_nodejs.dylib',
  win32: 'wcol_nodejs.dll',
};

/**
 * Write package `name` as a folder of `dir`: `package.json`, and `files`, each from its path.
 * Prints where.
 */
function folder(dir, name, fields, files) {
  const to = resolve(dir, name);
  mkdirSync(to, { recursive: true });
  writeFileSync(join(to, 'package.json'), `${JSON.stringify({ name, ...fields }, null, 2)}\n`);
  for (const [file, from] of Object.entries(files)) copyFileSync(from, join(to, file));
  console.log(to);
}

function addon(dir, platform = thisPlatform()) {
  const [os, cpu, libc = 'glibc'] = platform.split('-');
  const { version, homepage, repository, license, engines } = manifest;
  const licences = join(release, 'THIRD-PARTY-LICENSES');
  const fields = {
    version,
    description: `WCOL's native add-on for ${platform}: install \`${manifest.name}\``,
    homepage,
    repository,
    license,
    engines,
    os: [os],
    cpu: [cpu],
    ...(os === 'linux' && { libc: [libc] }),
    main: 'wcol.node',
  };
  folder(dir, packageOf(platform), fields, {
    'wcol.node': join(release, BUILT[os]),
    LICENSE: join(here, 'LICENSE'),
    // Made by the release (`.github/workflows/npm.yml`): a local build has none.
    ...(existsSync(licences) && { 'THIRD-PARTY-LICENSES': licences }),
  });
}

function wcol(dir) {
  const { name, ...fields } = manifest;
  const versions = PLATFORMS.map((platform) => [packageOf(platform), manifest.version]);
  const files = [...manifest.files, 'README.md', 'LICENSE'].map((file) => [file, join(here, file)]);
  fields.optionalDependencies = Object.fromEntries(versions);
  folder(dir, name, fields, Object.fromEntries(files));
}

const [what, dir, platform] = process.argv.slice(2);
const makes = { addon, wcol };
if (!makes[what] || !dir) throw new Error('usage: node nodejs/pack.js addon|wcol <dir>');
makes[what](dir, platform);
