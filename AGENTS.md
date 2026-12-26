# WCOL Implementation Guidelines

These are the design principles a change to WCOL is reviewed against. They are for anyone who writes code here, a person or a coding agent (agents read this file by its name). Most of the examples come from the coordinator that runs a query graph, in `src/runtime/` and `cloudflare/src/`, because the rules were first written for it; they apply to the Rust crates in the same way. How to build, test and send a change is in [CONTRIBUTING.md](CONTRIBUTING.md).

## Engineering philosophy

Write clean, minimal, functional code. Prioritize simplicity, correctness, readability and performance.

**Prefer elegant composition of small, well-defined functions over large classes, stateful abstractions or complex orchestration frameworks.**

The goal is not merely to make the tests pass. The implementation should make the system easier to understand, maintain and extend.

### 1. Functional core, imperative shell

Separate pure decisions from side effects.

**Pure logic:**
- Graph traversal and task selection
- Placement and transport decisions
- Recovery and replay planning
- Validation and state transition decisions
- Deterministic key and identifier generation
- Result and manifest construction

**Side effects:**
- Durable Object RPC
- R2 reads and writes
- SQLite transactions
- WASM execution
- Stream consumption
- Alarm scheduling

Pure functions should receive their dependencies explicitly, return values without mutation of external state, and be straightforward to unit test.

The imperative layer should execute decisions made by the pure core.

For example:

```typescript
// src/runtime/coordinator/run-graph.ts: the graph as the runner drives it
const shape = graphShape(plan);

// src/runtime/coordinator/job-replay.ts: the sinks a new attempt must run again
const sinks = sinksToReplay(plan, durableTaskIds);

// cloudflare/src/coordinator/record.ts: what follows a failed attempt
const next = decideRetry(record, errorClass);
```

These functions perform no I/O.

### 2. DRY: one implementation of each concept

This is particularly important for the graph runner.

There must be:

- One executable graph representation
- One graph scheduler
- One task execution contract
- One mechanism for opening graph edges
- One recovery path using the same runner
- One definition of task states and transitions

Do not duplicate orchestration for JSON, Parquet, concat, local execution or remote execution.

Differences belong in explicit plan data, sink implementations and narrow I/O adapters.

**Do not create a second implementation because it seems easier for one particular use case.**

Equally, avoid premature abstractions. Two similar functions are preferable to a complicated generic abstraction that obscures their differences.

### 3. Small functions, explicit data flow

Functions should have one clear responsibility.

Prefer:

```typescript
// Recovery of a lost attempt, as `recoverGraphJob` in cloudflare/src/coordinator/submit.ts does it.
const descriptor = await loadDescriptor(ctx, jobId, digest);
const next = decideRetry(record, "retryable");
const prepared = await loadPrepared(ctx, jobId, descriptor, digest);
const ran = await runPrepared(ctx, record, prepared, attempt, failTaskId);
await finishPrepared(ctx, record, prepared, ran, attempt, inline);
```

Avoid functions that mix loading, validation, planning, execution, retries, persistence and response formatting.

Keep dependency direction clear:

```text
Pure planning and graph logic
              ↑
Execution and recovery orchestration
              ↑
Cloudflare adapters / I/O
```

Infrastructure should depend on domain logic, not the reverse.

### 4. Use explicit types

Prefer discriminated unions and exhaustive matching over optional fields, string comparisons and implicit state.

- Make illegal states difficult to represent.
- Distinguish ephemeral stream completion from durable task completion.
- Use explicit attempt identities.
- Keep graph definitions immutable after planning.
- Keep runtime execution state separate from the graph.
- Validate external input once at the boundary.

In Rust, prefer enums, pattern matching and `Result`.

In TypeScript, prefer `readonly` data structures, discriminated unions and exhaustive switches where appropriate.

Avoid `any`, non-null assertions, boolean mode flags and broad casts unless unavoidable and documented.

### 5. Minimize mutable state

Mutable state is appropriate where necessary for performance, streaming and external resources.

However:

- Keep mutation local and ownership obvious.
- Avoid hidden shared state.
- Avoid mutable global registries.
- Avoid storing state that can cheaply be derived.
- Do not maintain two sources of truth for the same information.

The physical graph is authoritative for computation, placement and transport.

The ledger (the job record and its durable task rows, section 15) is authoritative for execution state.

R2 stores immutable programs and durable outputs.

### 6. Keep async execution understandable

Concurrency should be bounded and explicit.

- Avoid unbounded `Promise.all`.
- Use one small, reusable concurrency limiter.
- Separate RPC-opening limits from active-stream memory limits.
- Release permits in `finally` or on the appropriate lifecycle transition.
- Never hold a permit while waiting for nested work requiring that same permit.
- Respect streaming backpressure: graph fan-in is per-edge pull with a bounded ready-port scheduler (at most one pending read and one ready chunk per active port). Do not concatenate producer streams into one Wasm ingress.
- Propagate cancellation and errors deliberately.

Do not introduce custom concurrency machinery when existing primitives suffice.

Avoid deeply nested callbacks or recursive orchestration that hides resource ownership.

### 7. Recovery should be a planning operation

Do not build a separate recovery engine.

Recovery should:

1. Read the persisted graph and ledger.
2. Use a pure function to determine which tasks require replay.
3. Claim a new execution attempt transactionally.
4. Execute the selected work through the existing graph runner.
5. Commit the results with attempt fencing.

Keep leases, idempotency, replay and publication as distinct concepts.

Do not assume R2 and SQLite operations can be committed atomically together. Model external publication as a recoverable state transition.

### 8. Avoid unnecessary abstractions

Do not introduce:

- A generic workflow engine
- An event bus
- A new task scheduler
- An actor framework
- A general-purpose dependency injection container
- Additional graph representations
- Redundant wrapper classes
- Configuration options without a concrete use case

Use plain functions, data structures and narrow interfaces.

Reuse existing WCOL primitives, particularly the stream pool (`StreamPoolSession`) and its task programs, WCS frames and the executable physical graph.

Before adding an abstraction, check whether an existing concept already handles the responsibility.

### 9. Make error handling precise

- Return explicit, typed errors where practical.
- Fail early on invalid plans.
- Preserve the original cause of execution failures.
- Distinguish retryable infrastructure errors from permanent planning errors.
- Never silently fall back to another execution path.
- Do not swallow errors to keep a job appearing successful.

Recovery must be deliberate, not an accidental consequence of catching every exception.

### 10. Test behavior, not implementation details

Test pure functions directly with small, readable inputs.

Use integration tests for Cloudflare behavior and genuine multi-DO execution.

Important invariants:

- Identical graph and ledger inputs produce identical scheduling decisions.
- Every task executes on its planned slot.
- Every edge uses its declared transport.
- An attempt cannot commit after being superseded.
- Ephemeral streams are replayed when needed.
- Durable outputs are reused only when verified.
- No source data is silently lost or duplicated.
- Memory and concurrency remain bounded.

Avoid excessive mocking. Prefer real data structures and narrow fake I/O boundaries.

### 11. Respect existing architecture

Before changing code:

1. Read the relevant existing implementation.
2. Identify the smallest set of changes needed.
3. Reuse existing functions and types wherever possible.
4. Remove superseded paths rather than leaving duplicate implementations.
5. Update affected tests and documentation.

Do not perform broad refactoring unrelated to the task.

Do not retain obsolete branches, compatibility layers or configuration flags unless explicitly required.

### 12. Keep the codebase lean

After implementation:

- Remove dead code and unused imports.
- Eliminate duplicated execution logic.
- Prefer meaningful names over explanatory comments.
- Comment on non-obvious invariants and *why* decisions are made, not what straightforward code does.
- Keep modules cohesive and their public interfaces small.
- Avoid unnecessary allocation and copying, especially on WASM and streaming paths.
- Run formatting, linting and relevant tests.
- Report any remaining architectural duplication or technical debt.

### 13. Move data once

**Borrow input. Own retained state. Write directly to the destination. Materialize intermediate data only when necessary.**

This is the rule for every scanner and reducer kernel, not an optimization applied query by query.

- **Borrow input.** Decoders expose values where they already lie (a pinned page, a frame) rather than copying them into another buffer.
- **Own retained state.** Copy only what outlives its source: a group's key, an aggregate's state, a dictionary kept past its row group.
- **Write directly to the destination.** Compute the layout first, then write into the caller's buffer. Do not build an intermediate representation only to serialize it again.
- **Materialize only when necessary,** and count it: copy counters must show where bytes move, and an unmeasured counter reads as unmeasured, not zero.

Borrowing changes lifetimes, so state the invariant explicitly. A buffer lives as long as anything still borrows from it, not as long as the unit that consumed it: a page stays pinned while any lent value remains, and a batch is a consumption boundary, not a memory ownership boundary.

### 14. State must stay valid for as long as it is used

Caches, reservations and recorded positions are state with a lifetime. State the invariant that keeps each valid, and test it at its edges.

- **A cached identity stays valid for the cache's lifetime.** A key like an address identifies its value only while that value is alive: whoever caches by address holds the value too. (A freed dictionary's address reused by the next one made a stale acceptance table pass the wrong rows.)
- **Reservations derive from the representation.** Size a buffer from what its contents actually need, and write down the bound it relies on. (One acceptance byte per entry, with every entry charged at least 4 bytes, is a quarter of the dictionary room, not all of it.)
- **Storage does not move while positions into it are outstanding.** Grow or compact only at a boundary where nothing holds an index into it. (A tuple cache that grew mid-segment moved the slots its pending groups were about to fill.)

### 15. State

Every piece of state that outlives one call belongs to one of these areas. Name the area in review.

| Area | Holds | Rule |
| --- | --- | --- |
| Plan | graph, task programs, job descriptor | Immutable. Written once, keyed by digest. Placement is part of it. |
| Ledger | job record, durable task rows, checkpoints | The only execution truth. Every write is a transaction that checks the attempt. |
| Leases and timers | leases, alarms, heartbeats, deadlines | Liveness only. May start or end an attempt. Never carry or place results. |
| Outputs | attempt-named R2 objects, manifests, pointer | Immutable. Published once, by one pointer, in the fenced commit. |
| Attempt state | task state machines and their Wasm instances, spill runs, in-memory run state | Lives and dies with one attempt. Keyed by job, attempt and task. Never shared across jobs. |
| Transport | ports, slots, edges, pipes | Owned by the session or edge. Bounded. Sized by one function. |
| Host resources | compiled modules, allocators, colo, isolate registry, thread pools | Derivable. No per-job data. May size work, never decide results. |
| Telemetry | timings, traces, progress, profiles, live view | Write-only for execution. No decision reads it. |

- **A Wasm instance is attempt state.** Its memory holds sessions, outputs and the last error. Cache the compiled module, give each object its own instance, and drop the instance after the attempt or a trap. (One coordinator instance per isolate let one job's trap fail the next job there.)
- **Liveness is a heartbeat, not telemetry.** Every kind of task beats for its attempt as it makes progress, at a bounded rate, and the stall watchdog reads only those beats. (A watchdog that read progress telemetry failed working jobs whose scans, container reducers and finalizer wrote none.)
- **Each fact has one home.** Do not copy a plan fact into the ledger or a ledger fact into a second key, and do not store what the status response can derive.
- **A flag that changes where a result goes is a state transition.** Record it in the ledger.
- **A value one host computes and another checks belongs on one side of the FFI.**

## Acceptance standard

Before considering the work complete, ask:

1. Could this be expressed with fewer concepts?
2. Is each responsibility implemented exactly once?
3. Can the important decisions be tested without R2, SQLite or Durable Objects?
4. Is mutation isolated and clearly owned?
5. Are concurrency and failure semantics explicit?
6. Does the implementation follow the physical graph rather than reconstructing orchestration?
7. Have obsolete code paths been removed?
8. Is each byte moved only where it must be: borrowed, retained, or written to its destination?
9. Does every piece of state live in one named area (section 15)?

**Prefer the smallest coherent implementation that preserves the architecture and satisfies the correctness requirements.**

Do not optimize for the fewest lines of code. Optimize for the fewest concepts, clear data flow, and the lowest long-term maintenance cost.