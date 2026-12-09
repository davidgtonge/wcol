import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { HttpRangeSource } from "../src/runtime/host/ports/http-range.ts";

describe("the full hits file over HTTP", () => {
  // Reads ClickHouse's public 14.8 GB file by range, so it runs only when asked to.
  const url = process.env.HITS_URL ?? "";
  it("reads its footer by range", { skip: url ? false : "set HITS_URL to read the full hits file" }, async () => {
    const source = new HttpRangeSource(url, { rangeOnly: true });
    const fileSize = await source.contentLength();
    assert.ok(fileSize > 1_000_000_000, `unexpected file size ${fileSize}`);
    const footer = await readParquetFooter((offset, length) => source.read(offset, length), fileSize);
    assert.ok(footer.byteLength > 100, "footer read failed");
  });
});
