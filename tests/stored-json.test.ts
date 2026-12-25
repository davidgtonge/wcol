/** JSON that WCOL reads back, or is answered with, is checked where it comes in. */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { catalogObject } from "../cloudflare/src/coordinator/iceberg.ts";
import { committedObjects, manifestParts } from "../cloudflare/src/coordinator/record.ts";

const bytes = (text: string) => new TextEncoder().encode(text);

describe("JSON read at a boundary", () => {
  it("takes a catalog's answer that is a JSON object, and calls any other retryable: a gateway's, not the catalog's", () => {
    assert.deepEqual(catalogObject(bytes('{"metadata-location":"s3://w/t.json"}'), "table db.t"), { "metadata-location": "s3://w/t.json" });
    for (const answer of ["<html>busy</html>", "[]", "null", '"moved"', ""]) {
      assert.throws(() => catalogObject(bytes(answer), "table db.t"), {
        errorClass: "retryable",
        message: "the Iceberg catalog's answer for table db.t is not a JSON object",
      });
    }
  });

  it("reads a staged manifest's parts, and calls one that names them otherwise a bug", () => {
    const parts = [{ objectKey: "out/a.parquet", bytes: 10, rows: 2, taskId: 1, attempt: 1 }];
    assert.deepEqual(manifestParts(JSON.stringify({ jobId: "j", parts })), parts);
    assert.deepEqual(manifestParts('{"parts":[]}'), []);
    for (const manifest of ["{}", '{"parts":[{"objectKey":"a"}]}', '{"parts":[null]}', "[]", "not json"]) {
      assert.throws(() => manifestParts(manifest), { errorClass: "bug", message: "a staged manifest does not name its parts" });
    }
  });

  it("reads an attempt's list of outputs, and calls one that names them otherwise a bug", () => {
    const objects = [{ taskId: 3, objectKey: "out/a.parquet", bytes: 10, partitionValues: [] }];
    assert.deepEqual(committedObjects(JSON.stringify(objects)), objects);
    for (const list of ["{}", '[{"taskId":3,"objectKey":"a","bytes":1}]', "[null]", "not json"]) {
      assert.throws(() => committedObjects(list), { errorClass: "bug", message: "an attempt's list of outputs does not name its objects" });
    }
  });
});
