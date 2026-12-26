import { R2MultipartWritePort, type R2MultipartSession } from "./ports/r2-write.ts";

/** Streaming Parquet bytes to one R2 object via multipart upload. */
export class ParquetUploadSink {
  private readonly port: R2MultipartWritePort;
  private bytes = 0;

  constructor(session: R2MultipartSession, objectKey: string, partBytes?: number) {
    this.port = new R2MultipartWritePort(session, objectKey, undefined, undefined, partBytes);
  }

  writePort = async (_port: number, chunk: Uint8Array): Promise<void> => {
    await this.port.write(chunk);
    this.bytes += chunk.byteLength;
  };

  async finish(): Promise<number> {
    await this.port.finish();
    return this.bytes;
  }

  async abort(_error: unknown): Promise<void> {
    await this.port.abort();
  }
}
