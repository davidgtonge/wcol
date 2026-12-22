// launch N ROUNDS: each round runs every command of a file (one per line: label<TAB>argv words
// split by \x1f) once, in an order drawn afresh each round (what ran just before a launch, DuckDB
// above all, changes its time by up to 2 ms, so a fixed order favours one build), and reports per
// label: time from spawn to the first stdout byte,
// to EOF, to exit reaped; user+sys CPU; minor faults; context switches. Medians and minima.
#define _GNU_SOURCE
#include <fcntl.h>
#include <spawn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
extern char **environ;
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }
static int cmp(const void *a, const void *b) { double x = *(double *)a, y = *(double *)b; return x < y ? -1 : x > y; }
enum { FIRST, EXIT, USER, SYS, FLT, VCSW, ICSW, FIELDS };
int main(int argc, char **argv) {
  int rounds = atoi(argv[1]);
  FILE *f = fopen(argv[2], "r");
  char *line = NULL; size_t cap = 0; int n = 0;
  char *labels[256], **args[256];
  while (getline(&line, &cap, f) > 0) {
    line[strcspn(line, "\n")] = 0;
    char *tab = strchr(line, '\t'); if (!tab) continue; *tab = 0;
    if (n == 256) break;
    labels[n] = strdup(line);
    char *rest = strdup(tab + 1), *save = NULL; char **av = calloc(64, sizeof *av); int k = 0;
    for (char *w = strtok_r(rest, "\x1f", &save); w; w = strtok_r(NULL, "\x1f", &save)) av[k++] = w;
    args[n++] = av;
  }
  double *v = calloc((size_t)n * FIELDS * rounds, sizeof *v); int failed[256] = {0};
  int order[256]; for (int c = 0; c < n; c++) order[c] = c;
  srand(7);
  for (int r = 0; r < rounds; r++) for (int i = 0; i < n; i++) {
    if (i == 0) for (int k = n - 1; k > 0; k--) { int j = rand() % (k + 1), was = order[k]; order[k] = order[j]; order[j] = was; }
    int c = order[i];
    if (failed[c]) continue;
    if (getenv("DROP") && system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null")) return 1;
    int p[2]; if (pipe2(p, O_CLOEXEC)) return 1;
    fcntl(p[1], F_SETPIPE_SZ, 1 << 20);
    posix_spawn_file_actions_t fa; posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_adddup2(&fa, p[1], 1);
    if (!getenv("KEEP_STDERR")) posix_spawn_file_actions_addopen(&fa, 2, "/dev/null", O_WRONLY, 0);
    char launch[64]; double t0 = now(); snprintf(launch, sizeof launch, "%.6f", t0); setenv("LAUNCHED_MS", launch, 1);
    pid_t pid; int rc = posix_spawnp(&pid, args[c][0], &fa, NULL, args[c], environ);
    if (rc) { fprintf(stderr, "%s: %s\n", args[c][0], strerror(rc)); return 1; }
    close(p[1]); static char buf[1 << 16]; double first = 0; ssize_t got;
    while ((got = read(p[0], buf, sizeof buf)) > 0) if (!first) first = now();
    int st; struct rusage u; wait4(pid, &st, 0, &u); double end = now(); close(p[0]);
    if (st) { failed[c] = 1; continue; }
    double *x = v + (size_t)c * FIELDS * rounds;
    #define PUT(k, val) x[(k) * rounds + r] = (val)
    PUT(FIRST, first ? first - t0 : 0); PUT(EXIT, end - t0);
    PUT(USER, u.ru_utime.tv_sec * 1e3 + u.ru_utime.tv_usec / 1e3); PUT(SYS, u.ru_stime.tv_sec * 1e3 + u.ru_stime.tv_usec / 1e3);
    PUT(FLT, u.ru_minflt); PUT(VCSW, u.ru_nvcsw); PUT(ICSW, u.ru_nivcsw);
    posix_spawn_file_actions_destroy(&fa);
  }
  int shown[] = {FIRST, EXIT, USER, SYS, FLT, VCSW, ICSW};
  printf("%-40s %9s %9s %9s %9s %8s %8s %8s %6s %6s\n", "label", "first_min", "first_med", "exit_min", "exit_med", "user", "sys", "minflt", "vcsw", "icsw");
  for (int c = 0; c < n; c++) {
    if (failed[c]) { printf("%-40s failed\n", labels[c]); continue; }
    double med[FIELDS], low[FIELDS];
    for (int k = 0; k < FIELDS; k++) { double *x = v + (size_t)c * FIELDS * rounds + (size_t)shown[k] * rounds; qsort(x, rounds, sizeof *x, cmp); low[k] = x[0]; med[k] = x[rounds / 2]; }
    printf("%-40s %9.2f %9.2f %9.2f %9.2f %8.2f %8.2f %8.0f %6.0f %6.0f\n", labels[c], low[FIRST], med[FIRST], low[EXIT], med[EXIT], med[USER], med[SYS], med[FLT], med[VCSW], med[ICSW]);
  }
}
