#!/usr/bin/env bash
# The licences of what a release build of a crate links, to standard output: the crates, and the
# C libraries inside them, whose licences ask for their text to go with it.
#
#   scripts/third-party-licences.sh wcol > THIRD-PARTY-LICENSES
set -euo pipefail
cd "$(dirname "$0")/../rust"
linked=$(cargo tree --locked -p "$1" -e normal --prefix none --format '{p}' | grep -v '(.*[/\\]')
cargo metadata --locked --all-features --format-version 1 | python3 -c '
import json, pathlib, sys
linked = {tuple(line.split()[:2]) for line in sys.argv[1].splitlines()}
for p in json.load(sys.stdin)["packages"]:
    crate = (p["name"], "v" + p["version"])
    if crate not in linked:
        continue
    linked.remove(crate)
    print("=" * 80, p["name"], p["version"], p["license"], sep="\n")
    root = pathlib.Path(p["manifest_path"]).parent
    for f in sorted(root.rglob("*")):
        if f.is_file() and f.name.upper().startswith(("LICENSE", "LICENCE", "COPYING", "NOTICE")):
            print("-" * 80, f.relative_to(root), f.read_text(errors="replace"), sep="\n")
sys.exit(f"no licence for {linked}" if linked else 0)
' "$linked"
