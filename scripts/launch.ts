/**
 * A small C launcher that runs one command and reports what the OS counted for it, for the
 * benchmark drivers (`native-vs-duckdb.ts`, `matrix/run.ts`):
 *
 *   rusage-launch <report.json> [--cgroup <dir>] <command> [args...]
 *
 * It forks; the child, given `--cgroup`, first moves itself into that cgroup v2 directory (so
 * the command and everything it starts run inside its limits, the launcher outside), then
 * execs the command. The launcher waits for the child to exit without reaping it, reads its
 * counts (a reaped pid has none, and a reused one would be another process's), then reaps it
 * and writes them as JSON to the report:
 * - `status`: the exit status, or 128 + the signal that stopped it;
 * - `footprintPeakBytes`: on macOS the physical footprint at its highest
 *   (`ri_lifetime_max_phys_footprint`); Linux keeps none, so `null` there;
 * - `maxRssBytes`: the resident high-water mark (`ru_maxrss`);
 * - `writtenBytes`, `diskWrittenBytes`, `diskReadBytes`: on Linux `/proc/<pid>/io`'s `wchar`
 *   (every byte passed to a write), `write_bytes` (every byte sent to storage, counted when its
 *   page is dirtied, so spill deleted before writeback counts) and `read_bytes`; on macOS
 *   `ri_logical_writes`, `ri_diskio_byteswritten` and `ri_diskio_bytesread`.
 */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

/** What the OS counted for a process that has exited. */
export type Usage = {
  status: number;
  footprintPeakBytes: number | null;
  maxRssBytes: number;
  writtenBytes: number;
  diskWrittenBytes: number;
  diskReadBytes: number;
};

const LAUNCH_C = String.raw`
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#endif

/* The exited, unreaped pid's footprint peak (-1 where the OS keeps none), and the bytes it
   wrote, wrote to storage and read from storage. */
static int counts(pid_t pid, long long *footprint, unsigned long long io[3]) {
#ifdef __APPLE__
  struct rusage_info_v4 ri;
  if (proc_pid_rusage(pid, RUSAGE_INFO_V4, (rusage_info_t *)&ri) != 0) return -1;
  *footprint = (long long)ri.ri_lifetime_max_phys_footprint;
  io[0] = ri.ri_logical_writes, io[1] = ri.ri_diskio_byteswritten, io[2] = ri.ri_diskio_bytesread;
#else
  char path[64], name[32];
  unsigned long long value;
  snprintf(path, sizeof path, "/proc/%d/io", (int)pid);
  FILE *in = fopen(path, "r");
  if (!in) return -1;
  while (fscanf(in, " %31[^:]: %llu", name, &value) == 2) {
    if (!strcmp(name, "wchar")) io[0] = value;
    else if (!strcmp(name, "write_bytes")) io[1] = value;
    else if (!strcmp(name, "read_bytes")) io[2] = value;
  }
  fclose(in);
  *footprint = -1;
#endif
  return 0;
}

int main(int argc, char **argv) {
  if (argc < 3) return 2;
  const char *cgroup = NULL;
  char **command = argv + 2;
  if (!strcmp(argv[2], "--cgroup")) {
    if (argc < 5) return 2;
    cgroup = argv[3];
    command = argv + 4;
  }
  pid_t pid = fork();
  if (pid < 0) { perror("fork"); return 127; }
  if (pid == 0) {
    if (cgroup) {
      char procs[4096];
      snprintf(procs, sizeof procs, "%s/cgroup.procs", cgroup);
      int fd = open(procs, O_WRONLY);
      if (fd < 0 || write(fd, "0", 1) != 1) { perror(procs); _exit(126); }
      close(fd);
    }
    execvp(command[0], command);
    perror(command[0]);
    _exit(127);
  }
  siginfo_t info;
  if (waitid(P_PID, pid, &info, WEXITED | WNOWAIT) != 0) { perror("waitid"); return 127; }
  long long footprint;
  unsigned long long io[3] = {0, 0, 0};
  if (counts(pid, &footprint, io) != 0) { perror("counts"); return 127; }
  int status;
  struct rusage ru;
  if (wait4(pid, &status, 0, &ru) != pid) { perror("wait4"); return 127; }
#ifdef __APPLE__
  long long maxRss = ru.ru_maxrss; /* bytes */
#else
  long long maxRss = ru.ru_maxrss * 1024LL; /* KiB */
#endif
  char peak[24] = "null";
  if (footprint >= 0) snprintf(peak, sizeof peak, "%lld", footprint);
  FILE *out = fopen(argv[1], "w");
  if (!out) { perror("report"); return 127; }
  fprintf(out, "{\"status\":%d,\"footprintPeakBytes\":%s,\"maxRssBytes\":%lld,\"writtenBytes\":%llu,\"diskWrittenBytes\":%llu,\"diskReadBytes\":%llu}\n",
    WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status), peak, maxRss, io[0], io[1], io[2]);
  fclose(out);
  return 0;
}
`;

/** The launcher, compiled once into `dir`. */
export function launcher(dir: string): string {
  const source = path.join(dir, "rusage-launch.c");
  const bin = path.join(dir, "rusage-launch");
  if (!fs.existsSync(source) || fs.readFileSync(source, "utf8") !== LAUNCH_C || !fs.existsSync(bin)) {
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(source, LAUNCH_C);
    execFileSync("cc", ["-O2", "-o", bin, source], { stdio: "inherit" });
  }
  return bin;
}
