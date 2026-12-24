#!/bin/bash
# The wcol command's answers from files on a server, at URLs and in S3 (docs/ci.md, `answers`).
# Needs Linux and Docker, and reads the 500k sample from a server that it starts.
#
#   scripts/remote-answers.sh WCOL SERVE_FILES     # the two programs, as cargo built them
set -euo pipefail
wcol=$(realpath "$1") serve_files=$(realpath "$2")
cd "$(dirname "$0")/.."

work=$(mktemp -d)
"$serve_files" "$PWD" 127.0.0.1:0 5 > "$work/address" &
trap 'kill "$!"; rm -rf "$work"' EXIT
until [ -s "$work/address" ]; do sleep 0.1; done
address=$(< "$work/address")
path=data/hits_subset_500k.parquet
export WCOL="$wcol" AT_URL="$address/$path" IN_S3="s3://$path" AWS_ENDPOINT_URL_S3="$address"
# Made up: the server checks no signature.
export AWS_ACCESS_KEY_ID=made-up AWS_SECRET_ACCESS_KEY=made-up AWS_REGION=us-east-1

# In a container that Linux kills at 128 MB. Nothing may read the container's counters as it runs:
# that alone can save it (docs/ci.md).
cat > "$work/limited" <<'END'
#!/bin/bash
exec docker run --rm --network host --memory 128m --memory-swap 128m -v "$WCOL:/wcol:ro" \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION -e AWS_ENDPOINT_URL_S3 \
  ubuntu:24.04 /wcol "$@" --threads 1 --memory $((84 << 20))
END
chmod +x "$work/limited"

# ClickBench's 43 queries, each run by the command that follows, checked against DuckDB's answers.
clickbench() {
  local entry="$work/$1"
  mkdir "$entry"
  ln -s "$PWD/clickbench/wcol/queries.sql" "$entry/queries.sql"
  ln -s "$PWD/$path" "$entry/hits.parquet"
  printf '#!/bin/bash\n%s\n' "$2" > "$entry/query"
  chmod +x "$entry/query"
  echo "== $1"
  npx tsx scripts/clickbench-entry/answers.ts "$entry"
}
clickbench at-a-url 'exec "$WCOL" "$AT_URL" "$(cat)" --threads 4'
clickbench in-s3-within-128-mb "exec $work/limited \"\$IN_S3\" \"\$(cat)\""

# Four times the sample, so more than the limit: groups that spill, by numbers and by text, and a
# sort of text. Each answer is what the file on disk gives.
echo "== four times the sample within 128 MB"
while read -r sql; do
  "$wcol" --source "hits=$path,$path,$path,$path" "$sql" > "$work/expected"
  "$work/limited" --source "hits=$AT_URL,$IN_S3,$AT_URL,$IN_S3" "$sql" > "$work/answer"
  cmp "$work/expected" "$work/answer"
done <<'END'
SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC, WatchID LIMIT 10
SELECT URL, Title, COUNT(*) AS c, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY URL, Title ORDER BY c DESC, URL, Title LIMIT 10
SELECT WatchID, URL, Title FROM hits ORDER BY URL DESC, WatchID, Title LIMIT 1000
END
