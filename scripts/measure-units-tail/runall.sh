#!/bin/bash
# usage: runall.sh <bin> <threads> <outdir>
BIN=$1; T=$2; OUT=$3; mkdir -p $OUT
while IFS=$'\t' read -r name sql; do
  [ -z "$name" ] && continue
  rm -f $OUT/$name.tl
  WCOL_TIMELINE=$OUT/$name.tl $BIN ${FILE:-data/hits.parquet} "$sql" --threads $T --memory ${MEMORY:-12884901888} ${EXTRA} > $OUT/$name.json 2> $OUT/$name.err
done < ${QUERIES:-scripts/clickbench-queries.tsv}
