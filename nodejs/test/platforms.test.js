// Which add-on a process loads, by what Node.js says of it. `npm.yml` runs the tests and the packages
// on each platform.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { platformOf, PLATFORMS, thisPlatform } from '../platforms.js';

const on = (platform, arch, report) => platformOf({ platform, arch }, () => report);

test('a Linux is named by its C library, and any other system without a report', () => {
  const glibc = { header: { glibcVersionRuntime: '2.36' }, sharedObjects: ['/lib/x86_64-linux-gnu/libc.so.6'] };
  assert.equal(on('linux', 'x64', glibc), 'linux-x64');
  // As node:24-alpine reports itself.
  const musl = { header: {}, sharedObjects: ['/usr/local/bin/node', '/usr/lib/libgcc_s.so.1', '/lib/ld-musl-aarch64.so.1'] };
  assert.equal(on('linux', 'arm64', musl), 'linux-arm64-musl');
  // A program that has its C library inside it, and a path that only mentions musl.
  assert.equal(on('linux', 'x64', { header: {}, sharedObjects: ['/opt/ld-musl/node'] }), undefined);
  assert.equal(on('linux', 'x64', {}), undefined);
  const unasked = () => assert.fail('a report takes time');
  assert.equal(platformOf({ platform: 'win32', arch: 'x64' }, unasked), 'win32-x64');
});

test('this process runs on a platform WCOL has', () => {
  assert.ok(PLATFORMS.includes(thisPlatform()));
});
