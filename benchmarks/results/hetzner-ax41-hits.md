WCOL 4319bea7 is main before draft PR #73; WCOL be427e7a is main with #73 merged (the reducer count and scan floors sized to the
budget), measured alone at 256 MiB to 2 GiB with the same runner and limits (run hetzner-ax41-2026-12-20T11-18). Its line is
dashed.

ClickHouse here is 27.1.1.1029, the master build ClickHouse's installer fetched (as ClickBench's `clickhouse-parquet` install
does) when the box was set up; `cold-bench.yml` and `scripts/matrix/setup.sh` pin the 26.12.1.2964 release. Later runs on this
box keep 27.1.1.1029, so that they compare with these.
