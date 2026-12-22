# WCOL

Single (1 file) Parquet dataset.

[WCOL](https://github.com/davidgtonge/wcol) is a SQL engine for Parquet files, written in Rust (MIT). It runs natively on threads, as this entry does, and as WebAssembly on Cloudflare Workers and in the browser. It reads `hits.parquet` in place: there is nothing to load.

- **Install.** `install` builds WCOL's `native_run` command from source at the release pinned in `install`. Set `WCOL_REF` before the first install to build another tag or commit. It builds with the Rust toolchain the repository pins (`rust/rust-toolchain.toml`), in release with `--features native`. It takes a few minutes and about 4 GB of disk.
- **One process a query.** `query` runs a fresh `native_run hits.parquet '<sql>'` for every try, so nothing is kept between tries: like DuckDB (Parquet), each try opens the file and reads and parses its footer. The time is WCOL's own, measured in the process: from opening the file to the answer written to stdout. It does not count starting the process, which the benchmark measures as the startup time.
- **Default settings.** `native_run` runs one worker a core and plans as many scans, within a memory budget of the machine's memory less 1 GiB (three quarters of it on a machine of 4 GiB or less; a cgroup's `memory.max`, where less, counts as the machine's memory). Nothing is set for the benchmark.
- **Startup.** The startup query is `SELECT COUNT(*) FROM hits`, which opens the file and answers from its footer.
- **Queries.** `queries.sql` is ClickBench's text, unchanged. `length` counts characters, as in PostgreSQL and DuckDB (ClickHouse's counts bytes), so Q27 and Q28 average character lengths. `EventTime` is the file's integer seconds since the epoch, which `extract(minute FROM …)` and `DATE_TRUNC('minute', …)` take as UTC; `EventDate` is its day number, compared with date literals as days.
- **Answers.** Dates print as day numbers and Q42's minutes as seconds since the epoch, as the file stores them.
