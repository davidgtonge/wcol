// Run a WASI program on Node's V8, the engine Workers run: cargo's runner for `wasm32-wasip1`
// (rust/.cargo/config.toml). Its exit code is the program's; a trap, as a failed test ends in
// where a panic aborts, is an uncaught error, which fails the run too.
import { readFile } from "node:fs/promises";
import { WASI } from "node:wasi";

const args = process.argv.slice(2);
const wasi = new WASI({ version: "preview1", args });
const { instance } = await WebAssembly.instantiate(await readFile(args[0]), wasi.getImportObject());
process.exitCode = wasi.start(instance);
