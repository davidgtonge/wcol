#!/bin/bash
# Where WCOL's cold runs spend their time (.github/workflows/cold-bench.yml): for each query of the
# entry's queries.sql, the page cache dropped with ClickBench's own helper, then one native_bench
# process in timing mode (--timing: no counted run, no counting) with three runs. Its first run
# reads and parses the footer from disk, plans and runs: a cold run, split into footer, plan,
# opening, steps and the rest. The other two take the footer from the process's cache, as a
# long-lived host's runs would: hot runs that read no footer, unlike the entry's, a process a try.
#
#   wcol-split.sh <ClickBench checkout> <native_bench> <out.jsonl> [native_bench flags...]
#
# Each line is native_bench's report of a query without its answer (the entry's answers are the
# ones checked), with the process's wall time from launch to exit.
set -eo pipefail
cb=$(cd "$1" && pwd)
bench=$(realpath "$2")
out=$3
shift 3
cd "$cb/wcol"
BENCH_DOWNLOAD_SCRIPT='' source ../lib/benchmark-common.sh

: > "$out"
at=0
while IFS= read -r sql || [ -n "$sql" ]; do
    [ -n "$sql" ] || continue
    line=$(jq -cn --arg name "Q$at" --arg sql "$sql" '{name: $name, sql: $sql}')
    bench_flush_caches
    bench_now_us; t0=$BENCH_NOW_US
    report=$("$bench" hits.parquet --timing --runs 3 "$@" <<< "$line")
    bench_now_us; t1=$BENCH_NOW_US
    jq -c --argjson wall "$(((t1 - t0) / 1000)).$(printf '%03d' $(((t1 - t0) % 1000)))" \
        'del(.answer) + {process_wall_ms: $wall}' <<< "$report" >> "$out"
    at=$((at + 1))
done < queries.sql
echo "wcol-split: $at queries"
