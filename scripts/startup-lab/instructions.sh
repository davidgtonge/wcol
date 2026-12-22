#!/bin/bash
# Instructions of short queries: instructions.sh <bins dir> <data dir> <bin>...
set -euo pipefail
bins=$1; data=$2; shift 2
count() { # file, sql
    printf '%s\t%s' "$1" "$2"
    for b in "${names[@]}"; do
        printf '\t%s %s' "$b" "$(valgrind --tool=cachegrind --cache-sim=no --cachegrind-out-file=/dev/null "$bins/$b" "$data/$1.parquet" "$2" 2>&1 | sed -n 's/.*I *refs: *//p' | tr -d ,)"
    done
    echo
}
names=("$@")
count hits 'SELECT COUNT(*) FROM hits'
count hits 'SELECT MIN(EventDate), MAX(EventDate) FROM hits'
count hits 'SELECT WatchID, EventTime, UserID, RegionID, SearchPhrase FROM hits WHERE CounterID = -1'
count 500k 'SELECT COUNT(*) FROM hits'
count 500k 'SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0'
