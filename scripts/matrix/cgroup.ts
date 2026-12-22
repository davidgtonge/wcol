/**
 * The runner's cgroup v2 boundaries (docs/matrix.md). The runner runs in a systemd scope with
 * the cpu, cpuset, io, memory and pids controllers delegated to it (`inScope` starts it there),
 * moves itself into a `runner` leaf, and makes one child cgroup per measurement: an engine's
 * processes for one query (its tries, and a server's whole life) or one startup.
 *
 * A measurement's cgroup has `memory.max` (the hard limit, or none), `memory.swap.max` 0 (no
 * swap: the system's swap is left alone), `memory.oom.group` (an OOM kill takes every process
 * of the engine), and `cpuset.cpus`. Engine processes enter it through the launcher's
 * `--cgroup` (`../launch.ts`) before they exec, so every process and thread is inside; the
 * runner, its launchers and its probes stay outside. Page cache the engine reads in is charged
 * to it and counts toward its limit, as on a machine of that size.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

const CONTROLLERS = ["cpu", "cpuset", "io", "memory", "pids"];

/** Start this script again inside a delegated systemd scope, unless it is in one, and exit
 * with its status. Root is needed to make the scope; elsewhere it goes through sudo. */
export function inScope(): void {
  if (process.env.MATRIX_SCOPE === "1") return;
  const unit = `wcolbench-${process.pid}`;
  const command = [
    "systemd-run",
    "--scope",
    "--quiet",
    "--collect",
    "--slice=wcolbench.slice",
    `--unit=${unit}`,
    "-p",
    `Delegate=${CONTROLLERS.join(" ")}`,
    process.execPath,
    ...process.execArgv,
    ...process.argv.slice(1),
  ];
  const root = process.getuid?.() === 0;
  const ran = spawnSync(root ? command[0]! : "sudo", root ? command.slice(1) : ["--preserve-env", ...command], {
    stdio: "inherit",
    env: { ...process.env, MATRIX_SCOPE: "1" },
  });
  process.exit(ran.status ?? 1);
}

const write = (file: string, value: string) => fs.writeFileSync(file, value);
const read = (file: string) => fs.readFileSync(file, "utf8");

/** This process's delegated cgroup, set up for children: the process moved to a `runner` leaf
 * and the controllers enabled below. */
export function delegated(): string {
  const line = read("/proc/self/cgroup")
    .split("\n")
    .find((entry) => entry.startsWith("0::"));
  if (line === undefined) throw new Error("no cgroup v2 hierarchy");
  let root = path.join("/sys/fs/cgroup", line.slice(3).trim());
  if (path.basename(root) === "runner") root = path.dirname(root);
  const missing = CONTROLLERS.filter((controller) => !read(path.join(root, "cgroup.controllers")).split(/\s+/).includes(controller));
  if (missing.length > 0) throw new Error(`${root}: controllers ${missing.join(", ")} not delegated`);
  fs.mkdirSync(path.join(root, "runner"), { recursive: true });
  write(path.join(root, "runner/cgroup.procs"), String(process.pid));
  write(path.join(root, "cgroup.subtree_control"), CONTROLLERS.map((controller) => `+${controller}`).join(" "));
  return root;
}

export type Limits = { readonly memoryMax: number | null; readonly cpus: string };

/** A fresh cgroup under `root` with `limits`. */
export function create(root: string, name: string, limits: Limits): string {
  const dir = path.join(root, name);
  if (fs.existsSync(dir)) remove(dir);
  fs.mkdirSync(dir);
  write(path.join(dir, "cpuset.cpus"), limits.cpus);
  write(path.join(dir, "memory.swap.max"), "0");
  write(path.join(dir, "memory.oom.group"), "1");
  write(path.join(dir, "memory.max"), limits.memoryMax === null ? "max" : String(limits.memoryMax));
  return dir;
}

/** A cgroup's memory now, as `memory.stat` splits it. */
export type Sample = { readonly current: number; readonly anon: number; readonly file: number };

export function sample(dir: string): Sample {
  const stat = new Map(
    read(path.join(dir, "memory.stat"))
      .split("\n")
      .map((line) => line.split(" ") as [string, string]),
  );
  return { current: Number(read(path.join(dir, "memory.current"))), anon: Number(stat.get("anon") ?? 0), file: Number(stat.get("file") ?? 0) };
}

/** What the kernel kept for a cgroup over its life. */
export type Totals = { readonly peak: number; readonly oomKills: number };

export function totals(dir: string): Totals {
  const events = new Map(
    read(path.join(dir, "memory.events"))
      .split("\n")
      .map((line) => line.split(" ") as [string, string]),
  );
  return { peak: Number(read(path.join(dir, "memory.peak"))), oomKills: Number(events.get("oom_kill") ?? 0) };
}

/** A cgroup's counters that only grow: bytes it read from and wrote to one block device
 * (`io.stat`, its dirty pages' writeback counted when it happens), and the microseconds some
 * or all of its tasks stalled on memory (`memory.pressure`'s totals). One device, as `io.stat`
 * also counts a RAID's writes again on each of its disks. */
export type Counters = { readonly readBytes: number; readonly writtenBytes: number; readonly someUs: number; readonly fullUs: number };

export function counters(dir: string, device: string): Counters {
  const io = read(path.join(dir, "io.stat"))
    .split("\n")
    .find((line) => line.startsWith(`${device} `));
  const pressure = read(path.join(dir, "memory.pressure"));
  const count = (pattern: RegExp, text: string | undefined) => Number(pattern.exec(text ?? "")?.[1] ?? 0);
  return {
    readBytes: count(/rbytes=(\d+)/, io),
    writtenBytes: count(/wbytes=(\d+)/, io),
    someUs: count(/some .*total=(\d+)/, pressure),
    fullUs: count(/full .*total=(\d+)/, pressure),
  };
}

/** The block device a file is on, as `io.stat` names it (`major:minor`). */
export function deviceOf(file: string): string {
  const dev = fs.statSync(file).dev;
  const major = Math.floor(dev / 256) & 0xfff;
  const minor = (dev & 0xff) | (Math.floor(dev / 4096) & ~0xff);
  return `${major}:${minor}`;
}

/** The pids in a cgroup. */
export const pids = (dir: string): number[] =>
  read(path.join(dir, "cgroup.procs"))
    .split("\n")
    .filter((line) => line.length > 0)
    .map(Number);

/** Kill everything in a cgroup and remove it. */
export function remove(dir: string): void {
  if (!fs.existsSync(dir)) return;
  write(path.join(dir, "cgroup.kill"), "1");
  for (let tries = 0; tries < 200 && pids(dir).length > 0; tries++) spawnSync("sleep", ["0.05"]);
  fs.rmdirSync(dir);
}
