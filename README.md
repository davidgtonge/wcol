# WCOL

A high-performance query engine written in safe, readable, sans-I/O Rust.

## Why?

- Improving performance by just 10% can save a hell of a lot of compute (and trees).
- I wanted to prove that a solid architecture with clear, readable code can deliver best-in-class performance.
- I don't like long compile times (looking at you, DataFusion).
- I like a challenge and have implemented various columnar data stores and query engines over the last few years.
- I like Cloudflare's Durable Object primitive and wanted to see if I could build a Trino-like engine on top of it.

The result is WCOL. Originally, I was focused on building an efficient WASM columnar store. The scope expanded :-)

## The result

**Very memory efficient.** WCOL can execute queries that process gigabytes of data using less than 100 MB of RAM.

**Fast, especially at low memory.** WCOL achieves 1.6× DuckDB's performance in benchmark testing and remains effective under ridiculously low memory where other engines bail out.

**Portable.** Runs as a native multi-threaded binary, in the browser with Web Workers, or across a pool of Cloudflare Durable Objects, with the same core execution code reused across all three platforms.

## Use cases

Try out WCOL if:

- You've ever had memory issues with DuckDB.
- You want to squeeze out some extra performance from your existing analytical workloads.
- You want to run fully serverless queries over large Parquet datasets or Iceberg tables.
- You want to query data in the browser or another JavaScript environment.
- You want a query engine you can understand, hack on or include in your Rust project.
- You're in the DataFusion ecosystem and are tired of burning CPU cycles compiling.

## Quick start

Download the program for Linux, Mac or Windows: [docs/install.md](docs/install.md) has the commands, and the Node.js package.

Or build it from source. You need [Rust](https://rustup.rs) and a C compiler; the first build installs the Rust version the repository pins, and takes two to three minutes on a laptop.

```sh
git clone https://github.com/davidgtonge/wcol
cd wcol/rust
cargo build --release -p wcol --bin wcol
./target/release/wcol ../data/hits_subset_500k.parquet \
  "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 5"
```

It prints the five regions with the most page views as JSON, then the time it took. The file is a 500,000-row sample that comes with the repository. A table from one file is named `hits` unless `--table` says otherwise. Next: [the command](docs/command.md), [queries](docs/queries.md), and the SQL that runs in [docs/sql.md](docs/sql.md).

## Design and architecture

As coding agents become better and better at implementing code, I believe architecture becomes more important than ever.

This project has both a clear overarching architecture and some strict design constraints. These have enabled coding agents, with careful supervision, to build a query engine that is faster than DuckDB and runs with less memory, and uses the same core code whether running in a single process or distributed across hundreds of systems.

First, the constraints, as they give context to the architecture:

1. Ability to run on Cloudflare Durable Objects.
   - Must be able to run an individual task with 64 MB of memory or less.
   - Must compile to WASM with ideally less than 1 MB of compressed code (with new features we're up to 1.8 MB now).
2. A general-purpose SQL and computation engine. No special-casing benchmark queries.

These led to the following design choices:

1. **Sans-I/O.** Deterministic computation kernels, with effects such as I/O handled outside the kernels.
2. **Explicit state management.** Restrict state to as few places as possible, with clear ownership and lifecycles.
3. **Strict memory management.** Zero-allocation kernels. Allocating and freeing memory is treated as an effect. A task can finish its work and ask for more memory; it can't allocate memory itself.
4. **Explicit execution boundaries.** Computation is broken down into tasks that can be scheduled independently of where and how they execute.

## Execution architecture

The main architecture is based around these concepts:

**Coordinator** — Takes a query, plans it and creates a graph of scanner, reducer and finalizer jobs. Responsible for scheduling and coordinating execution, rather than performing the computation itself.

**Scanner** — Fetches, decodes and filters data. Where possible, performs partial aggregation before forwarding results, reducing the amount of data that needs to move through the system.

**Hash exchange** — Partitions intermediate data across reducers. For large queries, each scanner can fan out to multiple reducers, distributing both computation and memory requirements.

**Reducer** — Aggregates, sorts and joins data. Works within a memory budget and spills intermediate state to storage when necessary.

**Finalizer** — Combines the remaining results, performs final computation and produces the query output.

Each individual component (scanner, reducer, finalizer) doesn’t know about the others, and more importantly doesn’t know or care whether incoming bytes are from an RPC stream or transferred buffer.

There are some explainers (Claude generated) [here](https://wcol.dev/how-it-works/), that walk through the code and the architecture in more detail.

Performance/scaling metrics are [here](https://wcol.dev/benchmarks/), and docs are [here](https://wcol.dev/docs/).

Find a bug or missing a feature - please [raise an issue](https://github.com/davidgtonge/wcol/issues) (or a PR).

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) says how to build and test WCOL, what CI checks, and how a change is sent. The code is MIT licensed ([LICENSE](LICENSE)). Report a vulnerability privately, as [SECURITY.md](SECURITY.md) says.
