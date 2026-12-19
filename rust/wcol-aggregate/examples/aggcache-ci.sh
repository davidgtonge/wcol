#!/bin/bash
# Lab only (branch agg-cache-lab): time the aggcache strategies on a CI runner. aggcache-ci.sh <out>
# Captures ClickBench queries' rows from the 500k sample (DuckDB CLI on PATH), then runs each
# workload and strategy REPS times, interleaved, one process a run: wall.jsonl holds each run's
# counters and in-process wall time (scan and reduce, not generation), perf.jsonl perf stat's
# counters of the whole process at --stage all and --stage gen (or split), when perf works.
set -uo pipefail
out=$1
mkdir -p "$out"
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
bin=$root/rust/target/release/examples/aggcache
sample=$root/data/hits_subset_500k.parquet
reps=${REPS:-5}

cols() {
  case $1 in
    Q4|Q15) echo "UserID";;
    Q8) echo "RegionID, UserID";;
    Q16) echo "UserID, hex(SearchPhrase)";;
    Q32) echo "WatchID, ClientIP, IsRefresh, ResolutionWidth";;
    Q13) echo "hex(SearchPhrase), UserID FROM read_parquet('$sample') WHERE SearchPhrase <> ''";;
    Q33) echo "hex(URL)";;
    Q34) echo "1, hex(URL)";;
    # Q39's keys without its filter: the 500k sample has no row of counter 62 in July 2013.
    Q39) echo "TraficSourceID, SearchEngineID, AdvEngineID, hex(CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END), hex(URL)";;
  esac
}
# A query's SELECT body: its columns, FROM the sample unless they carry the query's filter.
body() { case "$(cols $1)" in *" FROM "*) cols $1;; *) echo "$(cols $1) FROM read_parquet('$sample')";; esac; }
for q in Q4 Q8 Q13 Q15 Q16 Q32 Q33 Q34 Q39; do
  duckdb -c "COPY (SELECT $(body $q)) TO '$out/$q.csv' (FORMAT csv, HEADER false);"
  "$bin" import --query $q --csv "$out/$q.csv" --out "$out/$q.cap"
  rm -f "$out/$q.csv"
done

# Workloads: name and aggcache arguments.
works=(
  "mixed-0.1|synth --rows 4000000 --card 0.1 --dist mixed --order random --key int"
  "mixed-0.5|synth --rows 4000000 --card 0.5 --dist mixed --order random --key int"
  "zipf-0.1|synth --rows 4000000 --card 0.1 --dist zipf --order random --key int"
  "uniform-0.1|synth --rows 4000000 --card 0.1 --dist uniform --order random --key int"
  "uniform-0.01|synth --rows 4000000 --card 0.01 --dist uniform --order random --key int"
  "uniform-1.0|synth --rows 4000000 --card 1.0 --dist uniform --order random --key int"
  "pair-mixed-0.5|synth --rows 4000000 --card 0.5 --dist mixed --order random --key pair"
  "text-zipf-0.1|synth --rows 2000000 --card 0.1 --dist zipf --order random --key text"
)
for q in Q4 Q8 Q13 Q15 Q16 Q32 Q33 Q34 Q39; do works+=("$q|cap --file $out/$q.cap"); done
strategies=${STRATEGIES:-"adaptive local forward cache:1:fifo:twohit cache:4:fifo:twohit cache:8:clock:twohit cache:8:clock:all front:1:fifo:twohit"}

perf_ok=0
perf stat -e instructions true >/dev/null 2>&1 && perf_ok=1
events=instructions,cycles,L1-dcache-load-misses,LLC-load-misses,dTLB-load-misses
stat() { # stat <file> <cmd...>: perf stat's counters as JSON fields
  perf stat -x, -e $events -o "$1" "${@:2}" > /dev/null
  awk -F, '$3 != "" && $1 ~ /^[0-9]+$/ { gsub(/[^A-Za-z0-9_]/, "_", $3); printf "\"%s\":%s,", $3, $1 }' "$1"
}
for rep in $(seq 1 "$reps"); do
  for w in "${works[@]}"; do
    name=${w%%|*} rest=${w#*|}
    args=${rest%%|*} ss=$strategies
    [ "$rest" != "$args" ] && ss=${rest#*|}
    for s in $ss; do
      line=$("$bin" $args --scan "$s" | tail -1)
      echo "{\"work\":\"$name\",\"rep\":$rep,${line#\{}" >> "$out/wall.jsonl"
      if [ "$perf_ok" = 1 ] && [ "$rep" = 1 ]; then
        base=gen; case $s in front:*) base=split;; esac
        all=$(stat "$out/p.txt" "$bin" $args --scan "$s" --stage all)
        less=$(stat "$out/p.txt" "$bin" $args --scan "$s" --stage $base)
        echo "{\"work\":\"$name\",\"scan\":\"$s\",\"all\":{${all%,}},\"$base\":{${less%,}}}" >> "$out/perf.jsonl"
      fi
    done
  done
done
echo "perf: $perf_ok"; wc -l "$out"/*.jsonl
