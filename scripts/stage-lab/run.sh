#!/bin/bash
# Lab driver (reducer-stage-lab, not for merge): main's native_bench and the branch's on each of
# QUERIES, alternately on one runner, each through scripts/native-vs-duckdb.ts (WCOL alone,
# answers checked against the cached oracle), one process per binary, query and round.
#
#   run.sh <hits.parquet> <out dir>
#
# Env: NB_MAIN, NB_BRANCH (native_bench), QUERIES (Q4,Q35,...), RUNS (timed runs a process),
# REPS (rounds; odd rounds run main first, even ones the branch), BUDGETS (GiB, "12" by
# default; each a round of its own, tagged with it), SPILL_ROOT.
set -u
hits=$1 out=$2
mkdir -p "$out/res" "$out/log"
for budget in ${BUDGETS:-12}; do
for rep in $(seq 1 "${REPS:-1}"); do
  order="main branch"
  [ $((rep % 2)) -eq 0 ] && order="branch main"
  for q in ${QUERIES//,/ }; do
    for name in $order; do
      nb=$NB_MAIN
      [ "$name" = branch ] && nb=$NB_BRANCH
      rm -f data/native-vs-duckdb/results-*.jsonl
      tag="$name-$q-$budget-$rep"
      ONLY="$q" DUCKDB=skip RUNS="${RUNS:-3}" THREADS=4 BUDGET_GIB=$budget KILL_GIB=$((budget + 1)) MIN_FREE_GIB=5 \
        NATIVE_BENCH="$nb" npx tsx scripts/native-vs-duckdb.ts "$hits" > "$out/log/$tag.txt" 2>&1 \
        || echo "FAILED $tag"
      cp data/native-vs-duckdb/results-*.jsonl "$out/res/$tag.jsonl" 2>/dev/null || echo "NO RESULT $tag"
      grep -h -E "^Q[0-9]+ " "$out/log/$tag.txt" | sed "s/^/$name /" | cut -c1-200
    done
  done
done
done
