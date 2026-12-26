# Glossary

WCOL's own words, each with where the code defines it. Where a word has a type, the type's comment is the authority, not this page.

## A query's parts

**Job.** One query as it is submitted and run, with its plan and its answer. On Cloudflare a job has a record and may take several attempts.

**Plan.** What the planner (`wcol-plan`) makes of a query: a logical plan, then a physical plan, then an execution graph. `rust/wcol-plan/src/plan/`.

**Shape.** What runs after a plan's scans, chosen once by the planner: `Shape` in `rust/wcol-plan/src/plan/physical_plan/shape.rs`. Each graph is built by matching on it. [architecture.md](../architecture.md) lists the shapes (gather, hash, rows, parts, range sort and the rest).

**Execution graph.** The tasks of a job and the edges between them, with each task's slot and each edge's transport. The planner writes it and every host runs it as written. `src/runtime/execution-graph.ts` is its TypeScript form.

**Task.** One unit of the graph with state of its own: a scan, a reducer, a join, a finaliser or a shard export (`TASK_KINDS` in `src/runtime/execution-graph.ts`; the Rust tasks are in `rust/wcol-exec/src/tasks/`).

**Task program.** What configures a task: which columns it reads, what it computes and filters, what it sends where. The planner writes programs and tasks run them; they travel as bytes. `rust/wcol-exec/src/program/`.

**Scan** (scanner). A task that reads a file, decodes it, filters it and, where it can, aggregates its share before sending it on. The Parquet scanner itself is `wcol-parquet`.

**Combiner.** The partial aggregation a scan does on its own rows before sending them: `rust/wcol-aggregate/src/combine.rs`.

**Reducer.** A task that merges the partial aggregates arriving on its inputs into one, within a memory budget, spilling what does not fit. `wcol-aggregate`.

**Hash exchange.** Scans send each group to one of several reducers by a hash of its key, so each reducer holds a share of the groups.

**Finaliser.** The last task: it merges what remains, sorts, limits, projects and writes the answer. `rust/wcol-exec/src/tasks/finalise/`. (The Rust code spells it `finalise`; the docs and TypeScript also say "finalizer".)

**Kernel.** A function that computes over borrowed columns into memory its caller owns, with no I/O and no knowledge of tasks. `rust/wcol-exec/src/kernels/`, and the filter kernels in `wcol-predicate`. Tasks call kernels; kernels never call tasks.

## Between tasks

**Edge.** The stream from one task to another. Its transport is in the plan: in process, colocated, or over Durable Object RPC (`EDGE_TRANSPORTS` in `src/runtime/execution-graph.ts`).

**Slot.** Where a task runs: one Durable Object on Cloudflare, one Wasm instance in the browser, a thread's work natively. Every task has a planned slot; the coordinator's own is `COORDINATOR_SLOT`.

**Port.** One end of an edge inside a task: an input slot or an output port of its stream pool, each holding one buffer at a time. `rust/wcol-exec/src/transport/ports.rs`.

**Stream pool.** One task's session with its host (`StreamPoolSession`, `rust/wcol-exec/src/stream_pool/`). The host feeds it bytes and performs the reads and spill it asks for; the session owns the step loop.

**WCS** (WCS1). WCOL's wire format: frames with a header, carrying batches of rows or partial aggregates along edges. `rust/wcol-data/src/wcs.rs` and `wcs_frame.rs`.

**Partial frame.** A frame of groups and their aggregate states, as a scan's combiner or a reducer sends them (a States frame), or a scan's rows forwarded for a reducer to aggregate (a Raw frame). `rust/wcol-aggregate/src/frame.rs`.

**Row frame.** A frame of plain rows, for the shapes that do not aggregate. `rust/wcol-data/src/wcs_row_stream/`.

## Reading

**Unit.** A piece of a file that a scan reads as one: a row group, or a run of them. The planner deals units to scans.

**Claim.** A scan's request for its next unit at run time. A scan that runs out takes a unit planned for another scan of the same file, and no unit goes to two scans. `src/runtime/coordinator/unit-claims.ts`, and natively `rust/wcol-host/src/run_native/claims.rs`.

**Late read.** For a top-k over wide rows, the columns that are only output are read in a second pass, for the winning rows alone.

**Sans-I/O.** A scanner, reducer or task never reads or writes anything itself. It returns an action that says what it needs, the host does it, and the completion resumes it. This is why the same code runs natively, in Wasm on Workers and in the browser.

## Memory

**Budget.** The memory a run may use: `--memory` on the command, or what the machine or container allows.

**Floor.** What a task must have to run at all: a reducer's table at its opening size, its spill block and its read buffer, for example. The native host reserves every task's floor before any task opens. `rust/wcol-host/src/run_native/floors.rs`.

**Grant.** Memory beyond its floor that a task asks for as it grows. The pool grants it from what the floors left, or refuses, and a refused task spills or does without. Floors plus grants never exceed the budget. `rust/wcol-host/src/run_native/memory.rs`.

**Spill.** Writing groups or rows that do not fit in memory to storage (local temporary files natively, R2 on Cloudflare) and reading them back later. A spilled piece is a **run**.

## Running on Cloudflare

**Coordinator.** The Durable Object that plans a job, runs its graph and publishes its answer. `cloudflare/src/coordinator/`.

**Node.** A Durable Object that runs scan and reducer tasks for one attempt. `cloudflare/src/node/`.

**Attempt.** One numbered run of a job. Every task and write carries the attempt's number, and a write from a superseded attempt changes nothing (fencing).

**Ledger.** The job's record and its durable task rows in the coordinator's storage: the only truth about execution state. `cloudflare/src/coordinator/ledger.ts`, and section 15 of [AGENTS.md](../../AGENTS.md).

## Errors and checks

**Error class.** Every failure is one of four: `refused` (valid input WCOL does not support, or a size limit), `bad_input` (the request or the data is wrong), `retryable` (infrastructure), `bug` (an invariant of WCOL's broke). `ErrorClass` in `rust/wcol-data/src/error.rs`; `WcolError` in `src/runtime/error-class.ts`.

**Oracle.** DuckDB, whose answers WCOL's are checked against. Tests use answers cached in the repository, so they need no DuckDB.

**Feature matrix.** The table of queries in `tests/fixtures/features/cases.jsonl`, each of which must match DuckDB, be refused for a stated reason, or be a listed gap.

**Speed gate.** The CI job that compares counts of work and instructions, not time, with a committed baseline. [speed-gate.md](../speed-gate.md).
