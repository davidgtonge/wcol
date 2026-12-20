#!/bin/bash
# Lab driver (frozen-agg-lab, not for merge): each of CONFIGS on each of QUERIES, one config after
# another for each query, through scripts/native-vs-duckdb.ts (WCOL alone, answers checked
# against the cached oracle), one native_bench process per config and query, under perf stat
# when PERF_EVENTS is set.
#
#   run.sh <hits.parquet> <out dir>
#
# Env: NB (native_bench), QUERIES (Q4,Q35,...), RUNS (timed runs a process), REPS (rounds),
# CONFIGS (lines `name|ENV=V ENV=V|hints JSON`), PERF_EVENTS (perf stat -e), SPILL_ROOT.
set -u
hits=$1 out=$2
mkdir -p "$out/res" "$out/perf" "$out/log"
wrapper="$out/nb.sh"
cat > "$wrapper" <<EOF
#!/bin/bash
if [ -n "\${PERF_EVENTS:-}" ]; then exec perf stat -x, -o "\$PERF_OUT" -e "\$PERF_EVENTS" -- "$NB" "\$@"; fi
exec "$NB" "\$@"
EOF
chmod +x "$wrapper"
for rep in $(seq 1 "${REPS:-1}"); do
  for q in ${QUERIES//,/ }; do
    while IFS='|' read -r name envs hints; do
      [ -z "$name" ] && continue
      rm -f data/native-vs-duckdb/results-*.jsonl
      tag="$name-$q-$rep"
      env $envs ${hints:+HINTS=$hints} ONLY="$q" DUCKDB=skip RUNS="${RUNS:-3}" THREADS=4 BUDGET_GIB=12 \
        KILL_GIB=13 MIN_FREE_GIB=5 NATIVE_BENCH="$wrapper" PERF_OUT="$out/perf/$tag.csv" \
        npx tsx scripts/native-vs-duckdb.ts "$hits" > "$out/log/$tag.txt" 2>&1 || echo "FAILED $tag"
      cp data/native-vs-duckdb/results-*.jsonl "$out/res/$tag.jsonl" 2>/dev/null || echo "NO RESULT $tag"
      grep -h -E "^Q[0-9]+ " "$out/log/$tag.txt" | sed "s/^/$name /" | cut -c1-200
    done <<< "$CONFIGS"
  done
done
