#!/usr/bin/env bash
# A program in a folder of its own, outside the workspace, on the crates that `cargo package` made
# (scripts/crates.ts), as crates.io would give them. It asks a query that WCOL does a part of, and
# fails if DataFusion did it alone.
#
#   scripts/crates-try.sh /tmp/try
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$1/src" "$1/crates" "$1/hits"
cd "$1"
for crate in "$repo"/rust/target/package/*.crate; do tar -xzf "$crate" -C crates; done
version=$(basename crates/wcol-datafusion-* | sed 's/^wcol-datafusion-//')
{
  cat << TOML
[package]
name = "try"
edition = "2021"

[dependencies]
wcol-datafusion = "=$version"
datafusion = { version = "56", default-features = false, features = ["sql", "parquet"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

[patch.crates-io]
TOML
  for crate in crates/*; do echo "$(basename "${crate%-"$version"}") = { path = \"$crate\" }"; done
} > Cargo.toml
cp "$repo/rust/wcol-datafusion/examples/accelerated.rs" src/main.rs
# The sample's 500,000 rows, as a table of the 3 million from which WCOL does a part.
for n in 1 2 3 4 5 6; do cp "$repo/data/hits_subset_500k.parquet" "hits/$n.parquet"; done
sql='SELECT "URL", COUNT(*) AS c FROM t GROUP BY "URL" ORDER BY c DESC LIMIT 3'
cargo run -- hits "$sql" | tee answer
grep -q WcolExec answer
