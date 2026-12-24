#!/bin/bash
# ClickBench's 43 queries by the wcol command, each in a container that Linux kills at its memory
# limit, against DuckDB's answers; then what a spill leaves for a slow disk to write
# (docs/ci.md, `low-memory`). Needs Linux, Docker and a machine with one disk.
#
#   scripts/low-memory-answers.sh WCOL PARTS    # the program, and a directory of hits in parts
set -euo pipefail
export WCOL=$(realpath "$1") PARTS=$(realpath "$2")
cd "$(dirname "$0")/.."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Runs the query on stdin within LIMIT, with FLAGS for wcol and DOCKER for its container.
cat > "$work/query" <<'END'
#!/bin/bash
files=$(cd "$PARTS" && printf '/hits/%s,' *.parquet)
exec docker run ${DOCKER:---rm} --memory "$LIMIT" --memory-swap "$LIMIT" -v "$WCOL:/wcol:ro" \
  -v "$PARTS:/hits:ro" ubuntu:24.04 /wcol --source "hits=${files%,}" "$(cat)" $FLAGS
END
chmod +x "$work/query"
ln -s "$PWD/clickbench/wcol/queries.sql" "$work/queries.sql"
ln -s "$PARTS" "$work/hits.parquet"

failed=0
# Nothing may read the container's counters as it runs: that alone can save it (docs/ci.md).
within() {
  echo "== $1 $2"
  LIMIT=$1 FLAGS=$2 npx tsx scripts/clickbench-entry/answers.ts "$work" || failed=1
}
# As a small machine runs it, by WCOL's defaults: a worker for each CPU and its own budget.
within 512m ""
# The least that the site says is enough for all 43 (docs/benchmarks.md).
within 96m "--threads 1 --memory 48000000"

# Q32 spills the most. On a disk slower than it writes, the pages the disk has yet to take must
# stay near an eighth of the limit, 64 MiB (`file_at::keep_pace`): without that they reached 93 to
# 125 MB here, and more on Linux 6.12, which then kills the process.
echo "== Q32 within 512m, on a disk of 100 MB/s"
disk=/dev/$(lsblk -ndo NAME,TYPE | awk '$2 == "disk" { print $1; exit }')
for _ in 1 2; do
  id=$(sed -n 33p "$work/queries.sql" | LIMIT=512m FLAGS="" DOCKER="-d --device-write-bps $disk:100mb" "$work/query")
  stat=/sys/fs/cgroup/system.slice/docker-$id.scope/memory.stat
  most=0
  while now=$(awk '/^file_(dirty|writeback) / { sum += $2 } END { print sum }' "$stat" 2> /dev/null) && [ -n "$now" ]; do
    [ "$now" -le "$most" ] || most=$now
    sleep 0.05
  done
  exited=$(docker wait "$id")
  docker rm "$id" > /dev/null
  echo "exit $exited, at most $((most / 1000000)) MB for the disk to write"
  [ "$exited" -eq 0 ] && [ "$most" -gt 0 ] && [ "$most" -le 80000000 ] || failed=1
done
exit "$failed"
