#!/bin/bash
# Install the matrix's engines under one directory, and nothing outside it (docs/matrix.md):
#
#   scripts/matrix/setup.sh <prefix> [wcol] [duckdb] [clickhouse] [node]
#
# - wcol: `native_run` (the ClickBench entry's binary, `--features native`) built in release,
#   from WCOL_SRC (a checkout, as on CI) or else from WCOL_REF fetched into <prefix>/wcol-src
#   and deleted after; with the toolchain rust/rust-toolchain.toml pins, installed under
#   <prefix>/rust if there is no cargo. The binary goes to <prefix>/wcol/<commit>/native_run, and
#   beside it `native_bench`, whose spill counters the runner records (`--wcol-bench`).
# - duckdb: the official CLI release DUCKDB_VERSION (v2.0.1, the version ClickBench publishes),
#   checked by SHA-256, to <prefix>/duckdb/<version>/duckdb.
# - clickhouse: the release CLICKHOUSE_VERSION (26.12.1.2964), checked by SHA-256, to
#   <prefix>/clickhouse/<version>/clickhouse.
#
# The versions and the ClickBench commit are cold-bench.yml's, which installs the same engines on
# CI.
# - clickbench: ClickBench's lib, duckdb-parquet and clickhouse-parquet at CLICKBENCH_COMMIT (the
#   commit the entry in clickbench/wcol was written against), to <prefix>/clickbench: the
#   other engines' query text and create.sql.
# - node: Node 24 to <prefix>/node, for the runner's TypeScript (type stripping, no packages),
#   only where `node` is missing or older than 22.18.
#
# Each step is skipped when its output exists. Stops when the prefix's disk has under
# MIN_FREE_GIB (10) free.
set -euo pipefail
prefix=$(mkdir -p "$1" && cd "$1" && pwd)
shift
MIN_FREE_GIB=${MIN_FREE_GIB:-10}
DUCKDB_VERSION=${DUCKDB_VERSION:-v2.0.1}
CLICKHOUSE_VERSION=${CLICKHOUSE_VERSION:-26.12.1.2964}
NODE_VERSION=v24.24.0
CLICKBENCH_COMMIT=${CLICKBENCH_COMMIT:-b3df95a0e7cdbb8e87cdf3fd54a695de0df40683}

free_gib() { df -B1G --output=avail "$prefix" | tail -1 | tr -d ' '; }
need_disk() {
    local free
    free=$(free_gib)
    if [ "$free" -lt $((MIN_FREE_GIB + $1)) ]; then
        echo "setup: $free GiB free, under $MIN_FREE_GIB GiB once $1 GiB more is used" >&2
        exit 1
    fi
}

case "$(uname -m)" in
    x86_64) arch=x86-64 duck=duckdb-cli-linux-amd64.tar.gz duck_sha=b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca
        ch=amd64 ch_sha=32324b144ff6095ac80332ecfbaa313d3a99f642ad4bbfdd82f12cebae6bff55
        node=linux-x64 node_sha=e18f625c59096773a08eabc889e41a9b44a265478ca3ad36441b66f8216dde17 ;;
    aarch64) arch=arm64 duck=duckdb-cli-linux-arm64.tar.gz duck_sha=84e37891fcc45c887e30220f51a4914995cd8174139e87f8efd311ac83c956a7
        ch=arm64 ch_sha=10bb430784305775a53496f25301c50dfea272e4e2205394b58ede135dff88af
        node=linux-arm64 node_sha=1d72b6c0f94bed300f455af7a57c373b1b899cf6768c51176b336a200db5de31 ;;
    *) echo "setup: unsupported machine $(uname -m)" >&2; exit 1 ;;
esac

install_wcol() {
    local src=${WCOL_SRC:-} fetched=no commit
    if [ -z "$src" ]; then
        need_disk 5
        src=$prefix/wcol-src
        rm -rf "$src"
        git init -q "$src"
        git -C "$src" fetch -q --depth 1 https://github.com/davidgtonge/wcol.git "${WCOL_REF:?WCOL_REF or WCOL_SRC}"
        git -C "$src" checkout -q FETCH_HEAD
        fetched=yes
    fi
    commit=$(git -C "$src" rev-parse HEAD)
    [ -x "$prefix/wcol/$commit/native_run" ] && [ -x "$prefix/wcol/$commit/native_bench" ] && { echo "wcol $commit: built"; return; }
    # A shared machine's own toolchain is left alone: one under the prefix, unless RUSTUP_HOME
    # and CARGO_HOME name another (CI's).
    if [ -z "${RUSTUP_HOME:-}" ]; then
        export RUSTUP_HOME=$prefix/rust/rustup CARGO_HOME=$prefix/rust/cargo
        [ -x "$CARGO_HOME/bin/rustup" ] || curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs |
            sh -s -- -y --profile minimal --default-toolchain none --no-modify-path
    fi
    export PATH=$CARGO_HOME/bin:$PATH
    rustup toolchain install "$(sed -n 's/^channel = "\(.*\)"/\1/p' "$src/rust/rust-toolchain.toml")" --profile minimal
    (cd "$src/rust" && nice cargo build --release --locked -p wcol --features native --bin native_run &&
        nice cargo build --release --locked -p wcol --features native,alloc-track-native --bin native_bench)
    mkdir -p "$prefix/wcol/$commit"
    cp "$src/rust/target/release/native_run" "$src/rust/target/release/native_bench" "$prefix/wcol/$commit/"
    [ "$fetched" = no ] || rm -rf "$src"
    echo "wcol $commit: $prefix/wcol/$commit/native_run"
}

install_duckdb() {
    local dir=$prefix/duckdb/$DUCKDB_VERSION
    [ -x "$dir/duckdb" ] && { "$dir/duckdb" --version; return; }
    need_disk 1
    mkdir -p "$dir"
    curl -fsSL --retry 5 -o "$dir/cli.tar.gz" "https://github.com/duckdb/duckdb/releases/download/$DUCKDB_VERSION/$duck"
    [ "$DUCKDB_VERSION" != v2.0.1 ] || echo "$duck_sha  $dir/cli.tar.gz" | sha256sum -c --quiet
    tar -xzf "$dir/cli.tar.gz" -C "$dir"
    rm "$dir/cli.tar.gz"
    "$dir/duckdb" --version
}

install_clickhouse() {
    local dir=$prefix/clickhouse/$CLICKHOUSE_VERSION name=clickhouse-common-static-$CLICKHOUSE_VERSION-$ch.tgz
    [ -x "$dir/clickhouse" ] && { "$dir/clickhouse" --version; return; }
    need_disk 2
    mkdir -p "$dir"
    curl -fsSL --retry 5 -o "$dir/$name" "https://github.com/ClickHouse/ClickHouse/releases/download/v$CLICKHOUSE_VERSION-stable/$name"
    [ "$CLICKHOUSE_VERSION" != 26.12.1.2964 ] || echo "$ch_sha  $dir/$name" | sha256sum -c --quiet
    tar -xzf "$dir/$name" -C "$dir" --strip-components 3 "clickhouse-common-static-$CLICKHOUSE_VERSION/usr/bin/clickhouse"
    rm "$dir/$name"
    # The binary decompresses itself on its first run: here, not in a timed one.
    "$dir/clickhouse" --version
}

install_clickbench() {
    local dir=$prefix/clickbench
    [ "$(git -C "$dir" rev-parse HEAD 2>/dev/null)" = "$CLICKBENCH_COMMIT" ] && { echo "clickbench $CLICKBENCH_COMMIT"; return; }
    rm -rf "$dir"
    git init -q "$dir"
    git -C "$dir" sparse-checkout set lib duckdb-parquet clickhouse-parquet
    git -C "$dir" fetch -q --depth 1 --filter=blob:none https://github.com/ClickHouse/ClickBench.git "$CLICKBENCH_COMMIT"
    git -C "$dir" checkout -q FETCH_HEAD
    echo "clickbench $CLICKBENCH_COMMIT"
}

install_node() {
    if command -v node >/dev/null && node -e 'const [a, b] = process.versions.node.split(".").map(Number); process.exit(a > 22 || (a === 22 && b >= 18) ? 0 : 1)'; then
        node --version
        return
    fi
    [ -x "$prefix/node/bin/node" ] && { "$prefix/node/bin/node" --version; return; }
    need_disk 1
    mkdir -p "$prefix/node"
    curl -fsSL --retry 5 -o "$prefix/node.tar.xz" "https://nodejs.org/dist/$NODE_VERSION/node-$NODE_VERSION-$node.tar.xz"
    echo "$node_sha  $prefix/node.tar.xz" | sha256sum -c --quiet
    tar -xJf "$prefix/node.tar.xz" -C "$prefix/node" --strip-components 1
    rm "$prefix/node.tar.xz"
    "$prefix/node/bin/node" --version
}

echo "setup: $arch, $(free_gib) GiB free under $prefix"
for engine in "${@:-wcol duckdb clickhouse clickbench node}"; do
    for one in $engine; do
        case "$one" in
            wcol) install_wcol ;;
            duckdb) install_duckdb ;;
            clickhouse) install_clickhouse ;;
            clickbench) install_clickbench ;;
            node) install_node ;;
            *) echo "setup: no engine $one" >&2; exit 2 ;;
        esac
    done
done
echo "setup: done, $(free_gib) GiB free"
