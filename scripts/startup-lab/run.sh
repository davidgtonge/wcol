#!/bin/bash
# Startup lab: launch-to-first-byte and launch-to-exit of native_run, warm and cold, and where the
# time goes. run.sh <dir with bins/> <data dir> <out dir> <bin>...; each <bin> is a name in bins/.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bins=$1; data=$2; out=$3; shift 3
mkdir -p "$out"
cc -O2 -o "$out/launch" "$here/launch.c"
S=$'\x1f'
queries() { # file label, then "name|sql" lines on stdin -> cases for every binary
    local file=$1 tag=$2 name sql
    while IFS='|' read -r name sql; do
        for b in "${names[@]}"; do printf '%s\t%s%s%s%s%s\n' "$tag $name [$b]" "$bins/$b" "$S" "$file" "$S" "$sql"; done
        if [ -n "${DUCK:-}" ]; then printf '%s\t%s%s-noheader%s-list%s-c%s%s\n' "$tag $name [duckdb]" "$DUCK" "$S" "$S" "$S" "$S" "${sql//FROM hits/FROM \'$file\'}"; fi
    done
}
names=("$@")
small='count|SELECT COUNT(*) FROM hits
minmax|SELECT MIN(EventDate), MAX(EventDate) FROM hits
limit10 *|SELECT * FROM hits LIMIT 10
filter count|SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0
filter limit10|SELECT UserID, SearchPhrase FROM hits WHERE AdvEngineID <> 0 LIMIT 10
group|SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10'
sample='count|SELECT COUNT(*) FROM hits
minmax|SELECT MIN(EventDate), MAX(EventDate) FROM hits
limit10 5col|SELECT WatchID, EventTime, UserID, RegionID, SearchPhrase FROM hits LIMIT 10
filter count|SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0
group|SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10'
full='count|SELECT COUNT(*) FROM hits
minmax|SELECT MIN(EventDate), MAX(EventDate) FROM hits'
slow='limit10 5col|SELECT WatchID, EventTime, UserID, RegionID, SearchPhrase FROM hits LIMIT 10
limit10 *|SELECT * FROM hits LIMIT 10
limit10 offset|SELECT UserID, URL FROM hits LIMIT 10 OFFSET 2000000
rare filter limit10 *|SELECT * FROM hits WHERE CounterID = 62 AND AdvEngineID = 2 LIMIT 10
rare filter limit10|SELECT UserID, URL FROM hits WHERE CounterID = 62 AND AdvEngineID = 2 LIMIT 10
like|SELECT COUNT(*) FROM hits WHERE URL LIKE '"'%google%'"'
like limit10 *|SELECT * FROM hits WHERE URL LIKE '"'%google%'"' LIMIT 10'
wide='limit10 *|SELECT * FROM hits LIMIT 10
point *|SELECT * FROM hits WHERE id = 150000
like|SELECT COUNT(*) FROM hits WHERE body LIKE '"'%google%'"'
filter limit10 *|SELECT * FROM hits WHERE title LIKE '"'%google%'"' LIMIT 10'
sample_wide='limit10 *|SELECT * FROM hits LIMIT 10
filter limit10 *|SELECT * FROM hits WHERE AdvEngineID <> 0 LIMIT 10
like|SELECT COUNT(*) FROM hits WHERE URL LIKE '"'%google%'"'
like limit10 *|SELECT * FROM hits WHERE URL LIKE '"'%google%'"' LIMIT 10'
onerg='sum|SELECT SUM(ResolutionWidth), AVG(UserID) FROM hits
group user|SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC LIMIT 10
group url|SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10
like|SELECT COUNT(*) FROM hits WHERE URL LIKE '"'%google%'"'
limit10|SELECT UserID, URL FROM hits LIMIT 10'
nodes() { sed -n 's/^\([^\t]*\)\[threads\]\t\(.*\)$/\1[threads n1]\t\2'"$S--nodes$S"'1/p' <<< "$1"; } # each case of the build `threads`, on one scan
{ printf 'true\t/bin/true\n'; queries "$data/small.parquet" small <<< "$small"; queries "$data/500k.parquet" 500k <<< "$sample"; } > "$out/warm.cases"
nodes "$(grep -E "filter|group" "$out/warm.cases")" >> "$out/warm.cases"
queries "$data/hits.parquet" full <<< "$full" > "$out/full.cases"
queries "$data/hits.parquet" full <<< "$slow" > "$out/slow.cases"
echo "## warm, small and 500k (100 rounds)"; "$out/launch" 100 "$out/warm.cases" | tee "$out/warm.txt"
echo "## warm, full footer (60 rounds)"; "$out/launch" 60 "$out/full.cases" | tee "$out/full.txt"
echo "## full, LIMIT (5 rounds)"; "$out/launch" 5 "$out/slow.cases" | tee "$out/slow.txt"
{ queries "$data/body300.parquet" body300 <<< "$wide"; queries "$data/body1k.parquet" body1k <<< "$wide"; queries "$data/500k.parquet" 500k <<< "$sample_wide"; queries "$data/onerg.parquet" onerg <<< "$onerg"; } > "$out/wide.cases"
echo "## wide texts, and one row group (30 rounds)"; "$out/launch" 30 "$out/wide.cases" | tee "$out/wide.txt"
echo "## cold: page cache dropped before each launch (15 rounds)"
for b in "${names[@]}"; do echo "## $b"; "$bins/$b" "$data/hits.parquet" 'SELECT * FROM hits LIMIT 10' 2>&1 | cut -c1-300 || true; "$bins/$b" "$data/500k.parquet" 'SELECT * FROM hits LIMIT 10' 2>&1 | cut -c1-300 || true; done | tee "$out/errors.txt"
grep -E ' count \[| limit10 (\*|5col) \[|minmax' "$out/warm.cases" > "$out/cold.cases"; cat "$out/full.cases" >> "$out/cold.cases"; [ $# = 1 ] || grep "limit10 5col" "$out/slow.cases" >> "$out/cold.cases"
DROP=1 "$out/launch" 15 "$out/cold.cases" | tee "$out/cold.txt"
