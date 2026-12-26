import type { R2UploadedPart } from "./r2-bucket.ts";
import { WcolError } from "../../error-class.ts";

/**
 * Format-agnostic multipart sink. It stores bytes and part receipts.
 * Callers decide when the byte stream is finished; this type does not
 * inspect page headers, schemas, or row groups.
 */

export const R2_PART_SIZE = 8 * 1024 * 1024;
/** R2's smallest non-final part. */
export const R2_MIN_PART_SIZE = 5 * 1024 * 1024;
const R2_MAX_PARTS = 10_000;
/** Backoff before the second part attempt; it doubles for each one after. */
const PART_RETRY_MS = 100;

export type { R2UploadedPart };

/**
 * One R2 multipart upload. Implementations talk to a bucket; they do not parse payloads.
 * A part's `body` is a view of the writer's staging buffer, valid until `uploadPart` settles.
 */
export interface R2MultipartSession {
  create(key: string): Promise<string>;
  uploadPart(uploadId: string, partNumber: number, body: Uint8Array): Promise<string>;
  complete(uploadId: string, parts: R2UploadedPart[]): Promise<void>;
  abort(uploadId: string): Promise<void>;
}

/**
 * Where a port's upload is. Only `creating` and `open` have anything in the bucket to abort.
 *
 *     empty ──> creating ──> open ──> done
 *       └──────────┴──────────┴──> aborted
 */
type Upload =
  /** No part sent yet: the bucket is asked for an upload with the first. */
  | { readonly kind: "empty" }
  /** The bucket is making the upload, and may never answer: an abort does not wait for `id`. */
  | Creating
  | Open
  /** Completed: its object is published. */
  | { readonly kind: "done" }
  /** Aborted by its caller, or by a part that kept failing. */
  | { readonly kind: "aborted" };
type Creating = { readonly kind: "creating"; readonly id: Promise<string> };
type Open = { readonly kind: "open"; readonly id: string; readonly parts: R2UploadedPart[] };

/**
 * One staging buffer (8 MiB unless the caller picks another part size) and one part upload
 * at a time. `write` resolves only after those bytes fit in the buffer, so a caller that
 * awaits it stops producing while a part is uploading. An `abort` may come while a `write` or
 * the `finish` awaits the bucket: that call then fails, and sends the bucket nothing more.
 */
export class R2MultipartWritePort {
  private readonly buffer: Uint8Array;
  private readonly maxAttempts: number;
  private readonly partBytes: number;
  private filled = 0;
  private upload: Upload = { kind: "empty" };
  private inFlightBytes = 0;
  private peakAccountedBytes = 0;

  constructor(
    private readonly session: R2MultipartSession,
    private readonly key: string,
    options: { readonly maxAttempts?: number; readonly partBytes?: number } = {},
  ) {
    this.maxAttempts = options.maxAttempts ?? 3;
    this.partBytes = options.partBytes ?? R2_PART_SIZE;
    if (this.partBytes < R2_MIN_PART_SIZE) throw new WcolError("bug", `multipart parts must be at least ${R2_MIN_PART_SIZE} bytes`);
    this.buffer = new Uint8Array(this.partBytes);
  }

  /** The most bytes held at once, staged and in flight: tests hold it to one part. */
  snapshot(): { peakAccountedBytes: number } {
    return { peakAccountedBytes: this.peakAccountedBytes };
  }

  async write(chunk: Uint8Array): Promise<void> {
    this.assertOpen();
    let offset = 0;
    while (offset < chunk.length) {
      if (this.filled === this.partBytes) await this.flushFullPart();
      const n = Math.min(this.partBytes - this.filled, chunk.length - offset);
      this.buffer.set(chunk.subarray(offset, offset + n), this.filled);
      this.filled += n;
      offset += n;
      this.noteAccounted();
    }
    if (this.filled === this.partBytes) await this.flushFullPart();
  }

  /** Publish the object. The final part may be shorter than the others. */
  async finish(): Promise<void> {
    if (this.filled > 0) {
      const body = this.buffer.subarray(0, this.filled);
      this.filled = 0;
      await this.putPart(body);
    }
    // Checked after the last part, not before: an abort may have come as it landed.
    this.assertOpen();
    const upload = this.upload;
    if (upload.kind !== "open" || upload.parts.length === 0) {
      // A bug, not a cut stream: see `HiveUploadSink.finish`.
      throw new WcolError("bug", "multipart upload received no bytes");
    }
    try {
      await this.session.complete(upload.id, upload.parts.slice());
    } catch (error) {
      await this.abort();
      throw error;
    }
    this.held(upload);
    this.upload = { kind: "done" };
  }

  /**
   * Abort the upload. One the bucket is still making is aborted once the bucket answers, which
   * this does not wait for. A finished upload stays.
   */
  async abort(): Promise<void> {
    const upload = this.upload;
    if (upload.kind === "done" || upload.kind === "aborted") return;
    this.upload = { kind: "aborted" };
    if (upload.kind === "open") await this.drop(upload.id);
    // An upload that was never made has nothing to abort.
    if (upload.kind === "creating") void upload.id.then((id) => this.drop(id), () => undefined);
  }

  private async drop(id: string): Promise<void> {
    try {
      await this.session.abort(id);
    } catch {
      // The original failure remains the caller's error.
    }
  }

  /** Writes wait for this, so the staging buffer is not refilled while its part uploads. */
  private async flushFullPart(): Promise<void> {
    this.filled = 0;
    await this.putPart(this.buffer.subarray(0, this.partBytes));
  }

  private async putPart(body: Uint8Array): Promise<void> {
    const upload = await this.opened();
    if (upload.parts.length >= R2_MAX_PARTS) {
      await this.abort();
      throw new WcolError("refused", `multipart upload exceeded ${R2_MAX_PARTS} parts`);
    }
    const partNumber = upload.parts.length + 1;
    this.inFlightBytes = body.byteLength;
    this.noteAccounted();
    try {
      const etag = await this.sendPart(upload, partNumber, body);
      upload.parts.push({ partNumber, etag });
    } finally {
      this.inFlightBytes = 0;
    }
  }

  /** Send a part, again if the bucket fails it; a part that keeps failing aborts the upload. */
  private async sendPart(upload: Open, partNumber: number, body: Uint8Array): Promise<string> {
    let lastError: unknown;
    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      if (attempt > 1) await new Promise((resolve) => setTimeout(resolve, PART_RETRY_MS * 2 ** (attempt - 2)));
      this.held(upload);
      const sent = await this.session.uploadPart(upload.id, partNumber, body).then(
        (etag) => ({ etag }),
        (error: unknown) => ({ error }),
      );
      this.held(upload);
      if ("etag" in sent) return sent.etag;
      lastError = sent.error;
      // A TypeError or RangeError is a bad call, not a transient R2 failure.
      if (lastError instanceof TypeError || lastError instanceof RangeError) break;
    }
    await this.abort();
    throw lastError instanceof Error ? lastError : new WcolError("retryable", "multipart part upload failed");
  }

  /** The upload a part goes to, asked of the bucket with the first. */
  private async opened(): Promise<Open> {
    this.assertOpen();
    if (this.upload.kind === "open") return this.upload;
    if (this.upload.kind === "creating") throw new WcolError("bug", "a part was sent while the first was still being sent");
    const creating: Creating = { kind: "creating", id: this.session.create(this.key) };
    this.upload = creating;
    const id = await creating.id.catch((error: unknown) => {
      // No upload was made: the next part asks for one again.
      if (this.upload === creating) this.upload = { kind: "empty" };
      throw error;
    });
    this.held(creating);
    const upload: Open = { kind: "open", id, parts: [] };
    this.upload = upload;
    return upload;
  }

  /** Throws unless `upload` is still this port's: it was aborted while a call awaited the bucket. */
  private held(upload: Creating | Open): void {
    if (this.upload !== upload) throw closed();
  }

  private assertOpen(): void {
    if (this.upload.kind === "aborted") throw closed();
    // After a finished one, nothing may write: the caller broke the order.
    if (this.upload.kind === "done") throw new WcolError("bug", "multipart upload is closed");
  }

  private noteAccounted(): void {
    const accounted = this.filled + this.inFlightBytes;
    if (accounted > this.peakAccountedBytes) this.peakAccountedBytes = accounted;
  }
}

/** A call on an aborted upload follows the failure that aborted it, whose class decides. */
const closed = () => new WcolError("retryable", "multipart upload is closed", { secondary: true });
