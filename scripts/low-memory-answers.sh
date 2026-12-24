#!/bin/bash
# ClickBench's 43 queries by the wcol command, each in a container that Linux kills at its memory
# limit, against DuckDB's answers (docs/ci.md, `low-memory`). Needs Linux and Docker.
#
#   scripts/low-memory-answers.sh WCOL PARTS    # the program, and a directory of hits in parts
set -euo pipefail
export WCOL=$(realpath "$1") PARTS=$(realpath "$2")
cd "$(dirname "$0")/.."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Nothing may read the container's counters as it runs: that alone can save it (docs/ci.md).
cat > "$work/query" <<'END'
#!/bin/bash
files=$(cd "$PARTS" && printf '/hits/%s,' *.parquet)
exec docker run --rm --memory "$LIMIT" --memory-swap "$LIMIT" -v "$WCOL:/wcol:ro" -v "$PARTS:/hits:ro" \
  ubuntu:24.04 /wcol --source "hits=${files%,}" "$(cat)" $FLAGS
END
chmod +x "$work/query"
ln -s "$PWD/clickbench/wcol/queries.sql" "$work/queries.sql"
ln -s "$PARTS" "$work/hits.parquet"

failed=0
within() {
  echo "== $1 $2"
  LIMIT=$1 FLAGS=$2 npx tsx scripts/clickbench-entry/answers.ts "$work" || failed=1
}
# As a small machine runs it, by WCOL's defaults: a worker for each CPU and its own budget.
within 512m ""
# The least that the site says is enough for all 43 (docs/benchmarks.md).
within 96m "--threads 1 --memory 48000000"
exit "$failed"
