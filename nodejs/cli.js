#!/usr/bin/env node
// The `wcol` command: the native one (`rust/wcol/src/command.rs`), which the add-on holds.

try {
  // Loaded here, so that a machine it does not run on gets a message.
  const { addon } = await import('./native.js');
  process.exitCode = addon.command(JSON.stringify(process.argv.slice(2)));
} catch (error) {
  console.error(/** @type {Error} */ (error).message);
  process.exitCode = 1;
}
