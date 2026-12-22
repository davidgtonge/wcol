#!/bin/bash
# checkout.sh <name> <dir>: a worktree of the build <name>, its refs (`refs`) merged in turn onto the
# first, so that builds compared with each other differ only in the branches they name.
set -euo pipefail
read -r base others < <(sed -n "s/^$1 //p" "$(dirname "$0")/refs")
git worktree add --detach "$2" "$base"
for ref in ${others:-}; do git -C "$2" -c user.name=lab -c user.email=lab@localhost merge -q --no-edit "$ref"; done
echo "$1: $base ${others:-} -> $(git -C "$2" rev-parse 'HEAD^{tree}')"
