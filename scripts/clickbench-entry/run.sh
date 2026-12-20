#!/bin/bash
# Run a ClickBench entry as ClickBench's cloud-init runs it (`cloud-init.sh.in`): the header lines
# from its template.json, then its ./benchmark.sh, then the closing lines, all into <entry>/log,
# which result.ts reads as ClickBench's sink does.
#
#   scripts/clickbench-entry/run.sh <ClickBench checkout> <system> <machine>
set -eo pipefail
cd "$1/$2"
rm -f log
{
    echo "System name: $(jq -r .system template.json)"
    echo "Proprietary: $(jq -r .proprietary template.json)"
    echo "Tuned: $(jq -r .tuned template.json)"
    echo "Tags: $(jq -c -r .tags template.json)"
    echo "Disk usage before: $(df -B1 / | tail -n1 | awk '{ print $3 }')"
} | tee -a log
SECONDS=0
./benchmark.sh 2>&1 | tee -a log
{
    echo "Disk usage after: $(df -B1 / | tail -n1 | awk '{ print $3 }')"
    echo "System: $2"
    echo "Machine: $3"
    echo "Total time: $SECONDS"
} | tee -a log
