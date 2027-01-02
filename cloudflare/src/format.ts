/**
 * Numbers as people read them, for the console and its findings. Pure: no DOM, no runtime
 * imports.
 */

const BYTE_UNITS = ["B", "KB", "MB", "GB", "TB"] as const;

/** Decimal units (KB = 1000 B), as the console shows data sizes. */
export function bytes(value: number): string {
  let n = value;
  let unit = 0;
  while (n >= 1000 && unit < BYTE_UNITS.length - 1) {
    n /= 1000;
    unit++;
  }
  return `${n >= 100 || unit === 0 ? Math.round(n) : n.toFixed(1)} ${BYTE_UNITS[unit]}`;
}

export const seconds = (ms: number): string => `${(ms / 1000).toFixed(1)} s`;

export const percent = (part: number, whole: number): string => `${Math.round((100 * part) / Math.max(whole, 1))}%`;

export function median(values: readonly number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted.length === 0 ? 0 : (sorted[Math.floor(sorted.length / 2)] ?? 0);
}

/** `s3`, `r1` or `finalizer`: a task as the console names it. */
export const taskName = (task: { role: string; index: number }): string =>
  task.role === "scan" ? `s${task.index}` : task.role === "reducer" ? `r${task.index}` : "finalizer";
