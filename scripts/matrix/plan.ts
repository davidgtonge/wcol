/**
 * The runner's decisions, pure (docs/matrix.md): which CPUs a configuration gets, how memory is
 * given, the order the engines take, and what a query's tries amount to.
 */
import { statusOf } from "./ci-results.ts";
import type { Engine, Status } from "./schema.ts";

/** A physical core and its hardware threads (`/sys/devices/system/cpu/*\/topology`). */
export type Core = { readonly id: string; readonly cpus: readonly number[] };

/** The CPUs for `vcpus`: up to the number of cores, the first thread of that many distinct
 * cores (no SMT sibling shares a core); past it, both threads of as many cores as needed. */
export function cpusFor(vcpus: number, cores: readonly Core[]): { cpus: number[]; physical: number } {
  const total = cores.reduce((sum, core) => sum + core.cpus.length, 0);
  if (!Number.isInteger(vcpus) || vcpus < 1 || vcpus > total) throw new Error(`${vcpus} vCPUs: the machine has ${cores.length} cores, ${total} CPUs`);
  if (vcpus <= cores.length) return { cpus: cores.slice(0, vcpus).map((core) => core.cpus[0]!).sort((a, b) => a - b), physical: vcpus };
  const perCore = Math.max(...cores.map((core) => core.cpus.length));
  const used = cores.slice(0, Math.ceil(vcpus / perCore));
  return { cpus: used.flatMap((core) => core.cpus).slice(0, vcpus).sort((a, b) => a - b), physical: used.length };
}

/** A cpuset list (`0-3,6`) of CPUs. */
export function cpuList(cpus: readonly number[]): string {
  const ranges: string[] = [];
  let start = cpus[0]!;
  for (let at = 1; at <= cpus.length; at++) {
    if (cpus[at] !== cpus[at - 1]! + 1) {
      ranges.push(start === cpus[at - 1] ? String(start) : `${start}-${cpus[at - 1]}`);
      start = cpus[at]!;
    }
  }
  return ranges.join(",");
}

/** Bytes of `256MiB`, `1GiB` or `0.5GiB`; `none` is no limit. */
export function memoryOf(text: string): number | null {
  if (text === "none") return null;
  const match = /^([\d.]+)\s*(MiB|GiB)$/i.exec(text.trim());
  if (!match) throw new Error(`memory ${text}: give MiB or GiB, or none`);
  return Math.round(Number(match[1]) * 2 ** (match[2]!.toLowerCase() === "gib" ? 30 : 20));
}

/** A configuration: vCPUs (`cpusFor`) and a hard memory limit (`null`: none). */
export type Cell = { readonly vcpus: number; readonly limit: number | null };

/** The configurations to run, in order: `--cells`' list (`4x32GiB,4x8GiB,6x2GiB`), for a grid
 * that is not every count by every limit; else each of `--cpus` with each of `--memory`. */
export function cellsOf(cells: string | undefined, cpus: string, memory: string): Cell[] {
  if (cells === undefined) return cpus.split(",").flatMap((vcpus) => memory.split(",").map((limit) => ({ vcpus: Number(vcpus), limit: memoryOf(limit) })));
  return cells.split(",").map((cell) => {
    const match = /^(\d+)x(.+)$/.exec(cell.trim());
    if (match === null) throw new Error(`cell ${cell}: give <vCPUs>x<memory>, as 4x1GiB`);
    return { vcpus: Number(match[1]), limit: memoryOf(match[2]!) };
  });
}

/** An engine's budget under a hard limit: three quarters of it, or all but 1 GiB where that is
 * more (past 4 GiB). The rest is for what no engine's budget counts (its binary, stacks, allocator
 * slack, huge pages) and the page cache: on the Hetzner grid that came to at most 125 MiB over the
 * budget up to 4 GiB, and huge pages added 100–200 MiB from a 4 GiB budget up, so a fixed 1 GiB
 * covers a large limit without leaving a quarter of it idle. No limit, no budget: the engine's
 * default. */
export const budgetOf = (limit: number | null): number | null =>
  limit === null ? null : Math.floor(Math.max(limit * 0.75, limit - 2 ** 30));

/** The engines in the order they take for `query`: rotated a place a query, so none is always
 * first after another's run. */
export const rotate = <T>(items: readonly T[], query: number): T[] => items.map((_, at) => items[(at + query) % items.length]!);

/** Numbers in [0, 1) drawn from `seed` (mulberry32): the same seed, the same numbers. */
function randomOf(seed: number): () => number {
  let state = seed | 0;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 2 ** 32;
  };
}

/** `items` in an order `random` picks (Fisher-Yates). */
function shuffled<T>(items: readonly T[], random: () => number): T[] {
  const order = [...items];
  for (let at = order.length - 1; at > 0; at--) {
    const other = Math.floor(random() * (at + 1));
    [order[at], order[other]] = [order[other]!, order[at]!];
  }
  return order;
}

/** One measurement of a run: an engine's query in a configuration. */
export type Step<E> = { readonly cell: Cell; readonly engine: E; readonly query: number };

/** A run's measurements in order, in rounds that each wait once for a quiet machine. Without a
 * seed a round is a configuration, its queries on each engine in turn. With one a round is a
 * query on every configuration and engine, in an order drawn anew for each query: a machine
 * whose disk slows down or speeds up during the run then does so for whole queries, not for one
 * configuration's total. An engine's neighbours are the others in its configuration. */
export function roundsOf<E>(cells: readonly Cell[], engines: readonly E[], queries: readonly number[], seed: number | null): Step<E>[][] {
  if (seed === null) return cells.map((cell) => queries.flatMap((query) => rotate(engines, query).map((engine) => ({ cell, engine, query }))));
  const random = randomOf(seed);
  return queries.map((query) => shuffled(cells, random).flatMap((cell) => shuffled(engines, random).map((engine) => ({ cell, engine, query }))));
}

/** A try as the runner saw it. */
export type Try =
  | { readonly kind: "ok"; readonly ms: number; readonly rows: string[][] }
  | { readonly kind: "failed"; readonly why: string }
  | { readonly kind: "timeout"; readonly why: string }
  | { readonly kind: "skipped" };

/** A query's status from its tries: ok only if every try ran; otherwise its first failure's,
 * an OOM kill in its cgroup counting as out of memory whatever the engine printed. */
export function statusOfTries(tries: readonly Try[], oomKills: number): { status: Status; why: string | null } {
  const failure = tries.find((one) => one.kind === "failed" || one.kind === "timeout");
  if (failure === undefined) return { status: "ok", why: null };
  if (failure.kind === "timeout") return { status: "timeout", why: failure.why };
  const why = failure.kind === "failed" ? failure.why : "";
  if (oomKills > 0) return { status: "out_of_memory", why: `the cgroup's OOM killer stopped it (${oomKills}): ${why}`.slice(0, 600) };
  return { status: statusOf(why), why };
}

/** Engines named on the command line, in the order given. */
export function enginesOf(text: string): Engine[] {
  const known: readonly Engine[] = ["wcol", "duckdb", "clickhouse", "polars", "datafusion"];
  return text.split(",").map((name) => {
    if (!known.includes(name as Engine)) throw new Error(`engine ${name}: one of ${known.join(", ")}`);
    return name as Engine;
  });
}

/** Queries `0-42`, `0,4,8` or `Q4,Q8`. */
export function queriesOf(text: string): number[] {
  return text.split(",").flatMap((part) => {
    const range = /^(\d+)-(\d+)$/.exec(part);
    if (range) return Array.from({ length: Number(range[2]) - Number(range[1]) + 1 }, (_, at) => Number(range[1]) + at);
    return [Number(part.replace(/^Q/i, ""))];
  });
}
