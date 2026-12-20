#!/bin/bash
# Spill lab driver (spill-lab, not for merge): main's native_bench, and the lab's under each
# config's env knobs, on each of QUERIES, every config in turn, the first config rotating by
# query, on one runner, each through scripts/native-vs-duckdb.ts (WCOL alone, answers checked
# against the cached oracle), one process per config, query and budget.
#
#   run.sh <hits.parquet> <out dir>
#
# Env: NB_MAIN, NB_LAB (native_bench), QUERIES (Q4,Q35,...), RUNS (timed runs a process),
# BUDGETS (GiB, fractions allowed; each a round of its own, tagged with it), CONFIGS (of main,
# unset, A, B5, B6, AB6, LZ4). The lab's reducers write their sizes to dims/<tag>.txt.
set -u
hits=$1 out=$2
mkdir -p "$out/res" "$out/log" "$out/dims"
read -r -a configs <<< "${CONFIGS:-main A B6 AB6}"
knobs() {
  case $1 in
    main | unset) ;;
    A) echo WCOL_LAB_RESERVE=1 ;;
    B5) echo WCOL_LAB_BITS=5 ;;
    B6) echo WCOL_LAB_BITS=6 ;;
    AB6) echo WCOL_LAB_RESERVE=1 WCOL_LAB_BITS=6 ;;
    LZ4) echo WCOL_LAB_LZ4=1 ;;
    *) echo "unknown config $1" >&2; exit 1 ;;
  esac
}
n=${#configs[@]}
for budget in ${BUDGETS:-1}; do
  kill=$(awk -v b="$budget" 'BEGIN { print b + 1 }')
  i=0
  for q in ${QUERIES//,/ }; do
    for k in $(seq 0 $((n - 1))); do
      name=${configs[$(((i + k) % n))]}
      nb=$NB_LAB
      [ "$name" = main ] && nb=$NB_MAIN
      rm -f data/native-vs-duckdb/results-*.jsonl
      tag="$name-$q-$budget"
      # shellcheck disable=SC2046
      env $(knobs "$name") WCOL_LAB_DIMS="$PWD/$out/dims/$tag.txt" \
        ONLY="$q" DUCKDB=skip RUNS="${RUNS:-3}" THREADS=4 BUDGET_GIB="$budget" KILL_GIB="$kill" MIN_FREE_GIB=5 \
        NATIVE_BENCH="$nb" npx tsx scripts/native-vs-duckdb.ts "$hits" > "$out/log/$tag.txt" 2>&1 \
        || echo "FAILED $tag"
      cp data/native-vs-duckdb/results-*.jsonl "$out/res/$tag.jsonl" 2>/dev/null || echo "NO RESULT $tag"
      grep -h -E "^Q[0-9]+ " "$out/log/$tag.txt" | sed "s/^/$name $budget /" | cut -c1-200
    done
    i=$((i + 1))
  done
done
