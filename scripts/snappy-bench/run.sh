#!/bin/sh
# run.sh SECONDS CUT FILE COLUMN,COLUMN... [FILE COLUMN,...]...: builds the libraries and runs them
# (src/main.rs). CXX is the C++ compiler, and CPU the processor that Rust and C++ both build for.
set -e
cd "$(dirname "$0")"
case $(uname -m) in
  x86_64) CPU=${CPU:-x86-64-v3} FLAG=-march ;;
  *) CPU=${CPU:-apple-m1} FLAG=-mcpu ;;
esac
case $CPU in
  x86-64) HAVE= ;;
  x86*) HAVE=-DSNAPPY_HAVE_SSSE3=1 ;;
  *) HAVE="-DSNAPPY_HAVE_NEON=1" ;;
esac
# What Snappy's own build finds and sets, which its Rust binding leaves out: without `NDEBUG` it
# checks itself as it runs.
export CXXFLAGS="$FLAG=$CPU -DNDEBUG -fno-exceptions -fno-rtti -DHAVE_ATTRIBUTE_ALWAYS_INLINE=1 -DHAVE_BUILTIN_CTZ=1 -DHAVE_BUILTIN_EXPECT=1 -DHAVE_BUILTIN_PREFETCH=1 $HAVE"
RUSTFLAGS="-C target-cpu=$CPU" cargo build --release --locked --quiet
exec "${CARGO_TARGET_DIR:-target}/release/snappy-bench" "$@"
