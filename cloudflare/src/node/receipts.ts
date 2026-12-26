/**
 * What a node task says of its run on its RPC body, where the body is not the task's rows: a
 * scan's receipt, and an upload's. Written by the node, read once by the coordinator. Pure.
 */
import type { ExportObject } from "../../../src/runtime/host/hive-upload-sink.ts";
import { receiptError, WcolError } from "../../../src/runtime/error-class.ts";

/** One edge's send, and how long the task it reaches took to accept all of it. */
export type EdgeAdmit = { partition: number; waitMs: number; sentAt: number };

/** A scan's run, once every edge has taken what it sent. */
export type ScanReceipt = {
  /** The partitions that got rows. The tasks of the others are told that no stream comes. */
  openedPartitions: number[];
  /** Everything the scan sent. */
  bytes: number;
  /** Bytes each opened partition sent, by partition. */
  partitionBytes: Record<string, number>;
  colo: string;
  invokedSlots: number[];
  admits: EdgeAdmit[];
  sourceReads: number;
  sourceReadBytes: number;
};

/** An upload's receipt: the objects the task wrote. */
export type UploadReceipt = { objects: ExportObject[] };

const isCount = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value) && value >= 0;
const isCounts = (value: unknown): value is number[] => Array.isArray(value) && value.every(isCount);
const isRecord = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const isAdmit = (value: unknown): value is EdgeAdmit => isRecord(value) && isCount(value.partition) && isCount(value.waitMs) && isCount(value.sentAt);
const isExportObject = (value: unknown): value is ExportObject =>
  isRecord(value) &&
  typeof value.objectKey === "string" &&
  isCount(value.bytes) &&
  (value.rows === undefined || isCount(value.rows)) &&
  Array.isArray(value.partitionValues) &&
  value.partitionValues.every((part) => typeof part === "string");

/**
 * A body's fields. The node always ends its body with a receipt or a failure's, so a body that
 * is no JSON at all (empty, or cut short) was lost on the way: another attempt may get it whole.
 * JSON that is not an object is the node's mistake.
 */
function receiptFields(body: Uint8Array, what: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder().decode(body));
  } catch {
    throw new WcolError("retryable", `${what} receipt did not arrive whole: ${body.byteLength} bytes that are not JSON`);
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) throw new WcolError("bug", `${what} receipt is not a JSON object`);
  return value as Record<string, unknown>;
}

/**
 * RPC boundary: a scan's receipt. Throws the failure it reports, if it reports one. A receipt
 * that is not whole is a bug: defaulted, a scan that named no partitions would read as one that
 * opened none, and the tasks it feeds would be told that nothing comes.
 */
export function readScanReceipt(body: Uint8Array): ScanReceipt {
  const fields = receiptFields(body, "scan");
  const failed = typeof fields.error === "string" ? receiptError({ error: fields.error, errorClass: fields.errorClass, secondary: fields.secondary }) : undefined;
  if (failed) throw failed;
  const { openedPartitions, bytes, partitionBytes, colo, invokedSlots, admits, sourceReads, sourceReadBytes } = fields;
  if (
    !isCounts(openedPartitions) ||
    !isCount(bytes) ||
    !isRecord(partitionBytes) ||
    !Object.values(partitionBytes).every(isCount) ||
    typeof colo !== "string" ||
    !isCounts(invokedSlots) ||
    !Array.isArray(admits) ||
    !admits.every(isAdmit) ||
    !isCount(sourceReads) ||
    !isCount(sourceReadBytes)
  ) {
    throw new WcolError("bug", "scan receipt is not whole");
  }
  return { openedPartitions, bytes, partitionBytes: partitionBytes as Record<string, number>, colo, invokedSlots, admits, sourceReads, sourceReadBytes };
}

/** RPC boundary: the objects an upload's receipt names. */
export function readUploadReceipt(body: Uint8Array): ExportObject[] {
  const { objects } = receiptFields(body, "parquet upload");
  if (!Array.isArray(objects) || !objects.every(isExportObject)) throw new WcolError("bug", "parquet upload produced no receipt");
  return objects;
}
