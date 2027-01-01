# LAB, never merged. trace.sh DIR WCOL: each query's steps, and where the processor time goes.
D=$1; W=$2; export TMPDIR="$RUNNER_TEMP/spill"
S=(); for t in lineitem orders customer part partsupp supplier nation region; do S+=(--source "$t=$D/$t.parquet"); done
for q in $(seq 1 22); do
  sql=$(sed '/^ *$/d' "$D/tpch_queries.sql" | sed -n "${q}p")
  echo "TRACE Q$q"
  CUT=420 WCOL_TRACE=1 "$W" "${S[@]}" --threads 4 --memory 12884901888 --row-cap 0 "$sql" 2>&1 >/dev/null | cut -c1-900 | sed "s/^/T$q /"
  perf record -q -F 999 -e cpu-clock -o "$RUNNER_TEMP/perf.data" "$W" "${S[@]}" --threads 4 --memory 12884901888 --row-cap 0 "$sql" >/dev/null 2>&1
  perf report -i "$RUNNER_TEMP/perf.data" --no-children --sort symbol --stdio 2>/dev/null | grep -E '^ +[0-9]' | head -${TOP:-22} | cut -c1-190 | sed "s/^/P$q /"
done
