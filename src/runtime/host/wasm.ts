import { errorClassOfCode, WcolError } from "../error-class.ts";
import { streamWasmExports, type PoolWasm, type WcolStreamWasm } from "./wasm-stream.ts";
import { streamWasmImports } from "./wasm-imports.ts";

/**
 * Instantiate a WCOL module from its compiled module or its bytes. Fetching or reading the
 * module is the entry point's: Node reads the release build (`wasm-node.ts`), a browser
 * compiles what it fetched, a Worker gets it bundled.
 */
export async function instantiateWasm(source: WebAssembly.Module | Uint8Array): Promise<WcolStreamWasm> {
  // Memory is filled in after instantiate. The trace import reads it synchronously.
  const bind: { memory?: WebAssembly.Memory } = {};
  const imports = streamWasmImports(bind);
  const instance =
    source instanceof WebAssembly.Module
      ? await WebAssembly.instantiate(source, imports)
      : (await WebAssembly.instantiate(source as Uint8Array<ArrayBuffer>, imports)).instance;
  const exports = streamWasmExports(instance);
  bind.memory = exports.memory;
  return exports;
}

/** Wasm32 linear-memory offsets from FFI are unsigned; JS number can look negative above 2GiB. */
export function wasmMemoryOffset(ptr: number): number {
  return ptr >>> 0;
}

export function wasmMemoryU8(wasm: Pick<PoolWasm, "memory">, ptr: number, byteLength: number): Uint8Array {
  if (byteLength <= 0) return new Uint8Array();
  const offset = wasmMemoryOffset(ptr);
  const buffer = wasm.memory.buffer;
  if (offset + byteLength > buffer.byteLength) {
    throw new WcolError("bug", 
      `wasm memory view out of bounds: offset=${offset} len=${byteLength} mem=${buffer.byteLength}`,
    );
  }
  return new Uint8Array(buffer, offset, byteLength);
}

function decodeWasmUtf8(wasm: PoolWasm, ptr: number, len: number): string {
  if (!ptr || !len) return "";
  return new TextDecoder().decode(wasmMemoryU8(wasm, ptr, len));
}

/** Last error from a stateless Wasm FFI call (planner, result JSON, stream-pool open), with its class. */
export function wasmLastError(wasm: PoolWasm, fallback: string): WcolError {
  const message = decodeWasmUtf8(wasm, wasm.wcs_last_error_ptr(), wasm.wcs_last_error_len());
  return new WcolError(errorClassOfCode(wasm.wcs_last_error_class()), message || fallback);
}
