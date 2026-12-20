#!/bin/bash
# One ClickBench entry through the cold bench (.github/workflows/cold-bench.yml, docs/ci.md), in a
# ClickBench checkout where the entry is installed and hits.parquet is at the checkout's top:
#
# 1. ClickBench's own driver runs it, as ClickBench's cloud-init does (../clickbench-entry/run.sh):
#    its startup time, then each query three times, the page cache dropped (and a server restarted)
#    before the first. Its ./query is wrapped (./query here) to record each try's wall time and
#    how much of hits.parquet the page cache held as the try started.
# 2. Its startup by kind, each kind three times, the median kept, timed with ClickBench's helpers:
#    - process: the engine's binary started to do nothing (`process` below), from dropped caches;
#    - cold: Q0 (SELECT COUNT(*) FROM hits, line 1 of the entry's queries.sql, which every engine
#      answers from the file's metadata) through ./query from dropped caches. A server is started
#      after the drop and before the clock: its own start is ClickBench's startup time;
#    - warm: Q0 the same way, with the page cache holding what a run just before read (the
#      binary, the footer), in a new engine process (a server restarted), so the engine holds
#      nothing of the file.
# 3. The threads and memory limit the engine ran with, as it reports them.
#
# THREADS and MEMORY_GIB, if set, are given to the engine through its own settings (`limit`); by
# default nothing is set and each engine takes the machine as ClickBench's entries do.
#
#   engine.sh <ClickBench checkout> <system> <machine> <out dir>
#
# Writes <out>/<system>.log (the driver's), .result.csv (its time of each try), .tries.csv (the
# wrapper's), .startup.jsonl and .settings.txt.
set -eo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cb=$(cd "$1" && pwd)
system=$2
machine=$3
mkdir -p "$4"
out=$(cd "$4" && pwd)
cd "$cb/$system"

case "$system" in
    wcol) process=(./native_run --version) ;;
    duckdb-parquet) process=(duckdb --version) ;;
    clickhouse-parquet) process=(./clickhouse --version) ;;
    polars) process=(myenv/bin/python3 -c 'import polars') ;;
    datafusion) process=(arrow-datafusion/target/release/datafusion-cli --version) ;;
    *) echo "engine.sh: no process command for $system" >&2; exit 2 ;;
esac

# The engine's threads and memory limit, as it reports them (a server running).
settings() {
    case "$system" in
        wcol)
            if [ -f native_run.bin ]; then cat native_run; fi
            echo "physical memory: $(($(getconf _PHYS_PAGES) * $(getconf PAGESIZE))) bytes (budget 3/4 unless --memory)"
            ./native_run hits.parquet 'SELECT COUNT(*) FROM hits' 2>&1 >/dev/null ;;
        duckdb-parquet)
            duckdb -no-agent hits.db -c "SELECT current_setting('threads') AS threads, current_setting('memory_limit') AS memory_limit" ;;
        clickhouse-parquet)
            ./clickhouse client --query "SELECT name, value, changed FROM system.settings
                WHERE name IN ('max_threads', 'use_query_cache', 'use_query_condition_cache') FORMAT TSV"
            ./clickhouse client --query "SELECT name, value FROM system.server_settings
                WHERE name IN ('max_server_memory_usage', 'max_server_memory_usage_to_ram_ratio') FORMAT TSV"
            grep -m1 "Changed setting 'max_server_memory_usage'" server-data/clickhouse-server.log | sed 's/.*Application: //' || true ;;
        polars)
            myenv/bin/python3 -c 'import polars as pl; print("threads", pl.thread_pool_size())'
            echo "memory: no limit (Polars takes none)" ;;
        datafusion)
            arrow-datafusion/target/release/datafusion-cli -q -c "SHOW datafusion.execution.target_partitions"
            echo "memory: no limit (the entry runs datafusion-cli without --memory-limit)" ;;
    esac
}

# THREADS and MEMORY_GIB through each engine's own settings. WCOL and DuckDB take them as flags
# from a shim in front of the binary (DuckDB's CLI reads no settings file under -c); ClickHouse
# from its server's users.d and config.d; Polars and DataFusion threads from their environment
# variables (neither has a memory limit here). The workflow also runs every engine under
# `taskset` to THREADS cores, which neither DuckDB nor ClickHouse sizes its threads by.
limit() {
    local threads=${THREADS:-} gib=${MEMORY_GIB:-} bytes
    [ -n "$threads$gib" ] || return 0
    bytes=$((${gib:-0} * 1073741824))
    case "$system" in
        wcol)
            [ -f native_run.bin ] || mv native_run native_run.bin
            printf '#!/bin/bash\nexec "${0%%/*}/native_run.bin" "$@"%s%s\n' \
                "${threads:+ --threads $threads}" "${gib:+ --memory $bytes}" > native_run
            chmod +x native_run ;;
        duckdb-parquet)
            local real
            real=$(readlink -f "$(command -v duckdb)")
            [ "${real##*/}" != duckdb.limited ] || return 0
            printf '#!/bin/bash\nexec %q%s%s "$@"\n' "$real" \
                "${threads:+ -cmd \"SET threads=$threads\"}" "${gib:+ -cmd \"SET memory_limit='${gib}GiB'\"}" \
                | sudo tee /usr/local/bin/duckdb.limited >/dev/null
            sudo chmod +x /usr/local/bin/duckdb.limited
            sudo ln -sf /usr/local/bin/duckdb.limited /usr/local/bin/duckdb ;;
        clickhouse-parquet)
            mkdir -p users.d config.d
            if [ -n "$threads" ]; then printf 'profiles:\n    default:\n        max_threads: %s\n' "$threads" > users.d/threads.yaml; fi
            if [ -n "$gib" ]; then printf 'max_server_memory_usage: %s\n' "$bytes" > config.d/memory.yaml; fi ;;
        polars) if [ -n "$threads" ]; then export POLARS_MAX_THREADS=$threads; fi ;;
        datafusion) if [ -n "$threads" ]; then export DATAFUSION_EXECUTION_TARGET_PARTITIONS=$threads; fi ;;
    esac
}

limit
if [ "$system" = clickhouse-parquet ]; then
    # ClickBench bars query result caches. ClickHouse's query cache is off unless a query sets
    # use_query_cache, and its query condition cache keeps MergeTree granules, not File(Parquet)
    # rows; both are set off here all the same, and settings() shows them as the server has them.
    mkdir -p users.d
    printf 'profiles:\n    default:\n        use_query_cache: 0\n        use_query_condition_cache: 0\n' \
        > users.d/no-result-cache.yaml
fi

# 1. ClickBench's driver, with ./query wrapped; the wrapper is gone again whatever happens.
[ hits.parquet -ef "$cb/hits.parquet" ] || ln -f "$cb/hits.parquet" hits.parquet
mv query query.engine
cp "$here/query" query
restore() {
    if [ -f query.engine ]; then mv -f query.engine query; fi
    if [ -f log ]; then cp log "$out/$system.log"; fi
    if [ -f result.csv ]; then cp result.csv "$out/$system.result.csv"; fi
    if [ -f tries.csv ]; then cp tries.csv "$out/$system.tries.csv"; fi
}
trap restore EXIT
rm -f result.csv tries.csv
"$here/../clickbench-entry/run.sh" "$cb" "$system" "$machine"
restore
trap - EXIT

# 2. Startup by kind, with ClickBench's own helpers (sourcing the driver runs nothing).
BENCH_DOWNLOAD_SCRIPT='' source ../lib/benchmark-common.sh
server=$(sed -n 's/^export BENCH_RESTARTABLE="*\([a-z]*\).*/\1/p' benchmark.sh)
server=${server:-yes}
q0=$(head -n 1 queries.sql)

stop() { if [ "$server" = yes ]; then ./stop >/dev/null 2>&1 || true; bench_wait_stopped; fi; }
start() { if [ "$server" = yes ]; then ./start >/dev/null 2>&1 || true; bench_check_loop; fi; }

# One run of Q0 through ./query, as the driver times a startup: WALL_US, and ENGINE_S, the time
# the engine reported.
q0_try() {
    local t0 raw
    bench_now_us; t0=$BENCH_NOW_US
    raw=$(printf '%s\n' "$q0" | ./query 2>&1 >/dev/null)
    bench_now_us; WALL_US=$((BENCH_NOW_US - t0))
    ENGINE_S=$(bench_extract_timing "$raw")
    ENGINE_S=${ENGINE_S:-null}
}

process_try() {
    local t0
    stop
    bench_flush_caches
    bench_now_us; t0=$BENCH_NOW_US
    "${process[@]}" >/dev/null 2>&1
    bench_now_us; WALL_US=$((BENCH_NOW_US - t0))
    ENGINE_S=null
}
cold_try() { stop; bench_flush_caches; start; q0_try; }
warm_try() { stop; start; q0_try; }

seconds() { printf '%d.%06d' $(($1 / 1000000)) $(($1 % 1000000)); }

# Three tries of a kind, as one JSON line: each try's wall and engine time, and the median wall.
measure() {
    local kind=$1 try=$2 walls=() engines=() i median
    for i in 1 2 3; do
        "$try"
        walls+=("$(seconds "$WALL_US")")
        engines+=("$ENGINE_S")
    done
    median=$(printf '%s\n' "${walls[@]}" | sort -g | sed -n 2p)
    printf '{"system":"%s","server":%s,"kind":"%s","wall_s":[%s],"engine_s":[%s],"median_wall_s":%s}\n' \
        "$system" "$([ "$server" = yes ] && echo true || echo false)" "$kind" \
        "$(IFS=,; echo "${walls[*]}")" "$(IFS=,; echo "${engines[*]}")" "$median" \
        | tee -a "$out/$system.startup.jsonl"
}

rm -f "$out/$system.startup.jsonl"
measure process process_try
measure cold cold_try
start
q0_try
measure warm warm_try

# 3. What the engine ran with.
settings 2>&1 | tee "$out/$system.settings.txt"
stop
