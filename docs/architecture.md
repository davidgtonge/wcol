# Architecture

WCOL runs a SQL query over Parquet in R2 as a graph of tasks spread over Durable Objects. All planning, decoding and query logic is Rust. TypeScript is the host: it moves bytes and streams between the Wasm and Cloudflare's APIs, and it runs the task graph that the planner produced.

## The pieces

| Piece | Where | Does |
|---|---|---|
| Front Worker | `cloudflare/src/worker.ts` | Serves the console, checks the API token, and routes `/jobs` to the shared coordinator, or to a job's own (`job-objects.ts`) |
| Coordinator | `WcolCoordinator` DO, one job at a time, coordinator Wasm | Reads the source footers, plans the job, runs the graph, finalizes the result and publishes it |
| Nodes | `WcolNode` DOs, node Wasm | Run scan and reducer tasks. Each job attempt has objects of its own, named `graph:{job}:a{attempt}:s{slot}` |
| Container reducers | `WcolReducer` DO and container, `rust/wcol-reducer-server` | A hash reducer with the instance's memory and local-disk spill. The coordinator uses them whenever the plan has hash reducers, unless the request says otherwise |
| R2 | one bucket, bound as `OUTPUT` | Source Parquet, spill runs, async results, Parquet output and manifests |

The node Wasm has no planner, so it stays small. The coordinator Wasm runs every kind of task too: a job of one scan runs there, and the browser downloads no other module. Its planner is compiled for size, as it runs once a query, and in both modules so is the parser of regular expressions, as a scan runs it once. The build script (`scripts/build-split-wasm.mjs`) fails if the default node Wasm grows past 1,960,000 bytes or 750,000 gzipped, or exports a planner symbol.

## A query, end to end

1. `POST /jobs` reaches the shared coordinator, which takes one job at a time. While it has one, it answers that another is to run apart, notes that job's id, and the front Worker sends it to a coordinator of its own. The shared coordinator alone decides, so a job never runs in both. A client `idempotencyKey` names the job, so a retried request finds the same one. A job on the shared objects has `shared_` before its id, and the id alone names every object of a job (`job-id.ts`).
2. The coordinator Wasm validates the body and lists its sources. The host reads each source's Parquet footer from R2 and pins its etag. A source that changes during the job fails it.
3. `wcol-plan` parses the SQL and builds a logical plan, then a physical plan: which columns each scan reads, which row groups each statistics check can skip, the requests that fetch them, and the shape that runs after the scans. Every task carries a compiled task program.
4. The plan is a footer answer, or scans and one of six shapes (`Shape`) after them. The graph is built by matching on it:
   - **Metadata only.** `COUNT(*)`, or `MIN`/`MAX` of an integer column whose every chunk has statistics: answered from the footer. Nothing is scanned.
   - **Gather.** Scans aggregate their share, and the coordinator merges what they send. This is used for up to 64 MiB of estimated group state on Workers and 8 MiB on the native host, where partitioning rows costs no network, and whenever one reducer's table holds the most groups there can be.
   - **Hash.** Scans partition their partial aggregates by key hash, and send each partition to its reducer. Reducers merge, and the coordinator's finalizer reads their outputs. The planner chooses a power-of-two reducer count from its estimate of group state.
   - **Rows.** Scans send their rows to one root, which sorts, limits and projects them. Under a sorted `LIMIT` each scan sends only its first rows.
   - **Hash windows.** Scans send each row by a hash of the columns all the query's windows partition by, to one of several window tasks, and one root sorts and limits what they compute. Where the query keeps only a rank's first rows (`rn <= 3`), each scan drops the others of each batch before it copies them, until a batch has few to drop. Rows written as Parquet in no order go to several roots, a file each. Native only.
   - **Parts.** An unordered Parquet export: each scan writes its own part.
   - **Range sort.** A sorted Parquet export on several nodes: scans split their rows by key range, and each range's worker sorts and writes its slice.
5. The coordinator runs the graph. Scans claim row groups at run time. The planner deals each scan a queue of units by cost, heaviest first, and every claim hands out the front of the fullest queue in the scan's group (its own on a tie). Heavy units start early on whichever scan has room, and the last units handed out are the lightest, so a slow scan finishes on light work. Only scans of one same file share units. A table of more files than scans is split into runs of row groups by cost, and each scan reads its own run, which may span files. So is a table where one scan would otherwise read far more than an even share: a large file beside a few small ones. A row top-k's scan instead queues its units by the best first key their footer statistics allow, best first, and gives its scanner one row group until its first bound: the bound tightens on its first units, and the scan passes over unread every later row group whose statistics leave no row the bound keeps.
6. The finalizer sorts, limits and formats. A `json` job answers inline if it finishes within the sync budget, and otherwise stores the result in R2 for `GET /jobs/{id}`. Parquet output is committed by publishing a manifest.

## Inside a task

Every task is a `StreamPoolSession` (in `wcol-exec`) running one program: a scan (decode → filter → combine → hash or range partition), a reducer, or the finaliser. The host feeds it bytes and streams, and the session owns the step loop, buffer sizes, end-of-input and errors. The same session runs natively (`run_native`, and the container reducer), so one implementation serves both hosts.

- **Decode.** The scanner (`wcol-parquet`) decodes Parquet pages into batches it lends to the filter and combiner in place, until its next step. Dictionary-encoded strings stay as dictionary indexes for as long as possible. A top-k over wide rows reads its output-only columns in a second pass, for the winning rows only.
- **Transport.** An edge between tasks is a stream of WCS frames, WCOL's wire format for batches and partial frames, carried over Durable Object RPC. Fan-in is pulled per edge, with at most one pending read and one ready chunk per port, so a slow consumer applies backpressure all the way to the R2 reads.
- **Joins.** Both tables' scans send their rows by the hash of the join's keys to join tasks, which run on nodes as reducers do. Their output goes to one root, or by hash to reducers when a `GROUP BY` follows. A task holds the rows of one side, the build side, and joins the other's as they come. An `INNER`, `FULL`, `LEFT` or `RIGHT JOIN` builds the side whose scans are taken to send fewer bytes, by its columns' size and the part of its rows its filter keeps, estimated from each row group's integer ranges (`join_plan/kept.rs`); `SEMI` and `ANTI JOIN` build the right, as they need only a left row's first match. A join of one scan a side runs whole on the coordinator. On a host that says what a graph is worth (below), many joins send no row at all. Where one side of an `INNER JOIN` is a table of one row for each integer key, a step reads that side first, into an array by key that all the scans share, and the other side's scan looks each of its rows up there (`sql_parser/looked_up.rs`, `program/lookup.rs`). It may take an eighth of the host's memory. Where a key comes twice, or there are more rows than that holds, the query is joined as above. And where only aggregates read the rows that share a key, they are grouped by it before the join, which then gets a row a key (`sql_parser/group_first.rs`). Where an inner join's small side is filtered, the join implies a set: a big row matches only if its key is one the small side kept. If the footers say that testing for it should repay the wait, a step finds those keys first and the big side's scans drop every other row before sending it (`sql_parser/implied.rs`). This is one more graph before the query's own, and one for each filtered table that the small side is itself joined to. The keys travel as a set of bits, one for each integer from the least to the greatest, which every scan on the host shares, so a set costs little however many keys it has. It may take a 32nd of the host's memory. Keys too far apart for that, and keys that are texts, travel as a list, which each scan makes ready for itself: of at most 65,536 values, and one for each 50 rows they would be tested on. If the step finds more than that, or more than 70% of what the big column holds, the query runs without the test. It groups them first, so that each counts once, but not where the footers say that the column looks like the small table's key: then it stops reading at the first key too many. And if the footers tell how many such keys the filter keeps, as they do of a run of dates, and that is too many, no step runs. A job that is refused for its memory runs again with no such step at all, neither a set nor a lookup. A value's correlated subquery, as in `v < (SELECT AVG(v) FROM big WHERE k = s.k)`, gets such a set too, of the keys that its reader's other predicates keep, and no other key's rows are grouped for it (`sql_parser/keys_within.rs`). So does an `EXISTS` or `NOT EXISTS` on equal keys alone, unless both queries read one table, which one read then answers. What waiting for a graph is worth is the host's to say (`graph_rows` in `PlannerHints`). The native host says it where every table is a local file. Workers, the browser, and a query with a file in S3 or at a URL wait for requests in each graph, and run without such steps. On the same hosts a join needs no step for the keys that its own build side sends. The build side's scans note each integer key of a row they send, as bits, and the probe side's scans open once those have ended and drop every row of another key before sending it (`execution_graph/sent_keys.rs`). That holds of a join that gives no row for a probe row without a match: an `INNER` or `SEMI JOIN`, and a `LEFT` or `RIGHT JOIN` that builds the side it keeps. The planner asks for it where the footers bound both keys, the keys sent are taken to match at most three quarters of the other side's rows, and to be at most three quarters as many as those, and the bits take no more than a set may, or than one byte for each probe row. A key between the least and the greatest of a build side that is one of the query's own files is taken to be in that file, as the order of a `lineitem` row is in `orders`, until a filter drops it. So a join of two whole tables does none of this, though `orders` has one in four of the integers between. A table that a step wrote may lack any, so its keys are taken to be spread evenly between its ends. A NULL key is not noted, as it matches nothing. If more keys were sent than estimated, the test drops few rows, and costs the wait and a look at a bit for each. A build side's text that only the output reads, of at most 8,192 values, is held as ids of one dictionary, so that a joined row copies an id and a Parquet writer has its dictionary made. A task holds up to 32 MiB of rows, less when tasks share its isolate, and spills the rest to R2. It joins what it spilled a part at a time, and of a part it builds the smaller side, unless it is a `SEMI` or `ANTI JOIN`: rows of one key are never parted, but then only one side's have to fit. Build rows whose key is NULL match nothing, so an outer join that keeps them sends them on as they come.
- **Memory.** A node reducer has a target, 16 MiB by default: a quarter of it for its group table, and the rest for spilled groups kept in memory. When the table fills, its groups spill in 16 partitions by hash, held in memory up to the target and written to R2 past it, and at the end the reducer rebuilds each partition in turn ([partitioned spill](../rust/wcol-aggregate/docs/partitioned-spill.md)). A Durable Object's isolate has 128 MB, shared with the Wasm's buffers, so this target is deliberately small. Container reducers run the same reducer with a larger budget, and spill to local disk.

## Attempts and recovery

A job runs as numbered attempts. An attempt claims a lease in the coordinator's SQLite storage, and every task and edge carries the attempt number. A node refuses work from an attempt that is not current, so a superseded attempt cannot commit. Every write an attempt makes to its job's record is one transaction fenced on the attempt still holding the job (`coordinator/ledger.ts`). Each attempt writes outputs under its own keys. Publication (the result record, or the Parquet manifest) is the commit. A Parquet attempt first stages its manifest under its own key and records that it is publishing; from then the job's result is that manifest, and a retry finishes publishing it (the create-once pointer, then the completion) instead of running another attempt. Those tries are capped as attempts are: when they run out the job fails, and its sweep keeps the files the staged manifest names, which the pointer may already name. An append to an Iceberg table (`coordinator/iceberg-append.ts`) publishes the same way, by a commit to the table's catalog: the snapshot id is in the job's descriptor from submit, the attempt stages what its manifest adds, and each try loads the table, stops if it has that snapshot, and otherwise asserts the head it builds on. What a commit holds is the planner's (`wcol_iceberg_append`), written by `wcol-iceberg`.

Every failure has a class, set where it starts and carried beside its message: Rust's `ErrorClass` (`wcol-data/src/error.rs`), read from the Wasm modules by code, and `WcolError` in TypeScript (`src/runtime/error-class.ts`). WCOL refuses the job (`refused`), its input is invalid (`bad_input`), infrastructure failed (`retryable`), or an invariant broke (`bug`). An error thrown over a Durable Object RPC keeps its class (the Workers' `enhanced_error_serialization` flag), but a stream over one says only that it broke: a scan's receipt carries its failure as data, and a reducer, on a node or in a container, answers the attempt's abort with its own first failure. A failure WCOL did not class came from the platform and is `retryable`. When a task fails, the attempt fails as a whole, and one pure decision, `decideRetry` (`coordinator/record.ts`), says what follows, for the request's own retries and alarm recovery alike: only a `retryable` failure runs again, up to three attempts in all. A stall (an attempt that makes no progress) is a `bug` and fails the job at once. Recovery is a planning step: the coordinator reads the persisted graph and starts a new attempt through the same runner. It reads the graph and the job's descriptor from R2, where they are written beside the first attempt, and again before a retry if that failed. An export or a model waits for both before it publishes, because recovery may have to finish the publication from them. A JSON job does not: once its commit is in the job's record, nothing recovers it.

## Idle cost

Nothing runs between jobs. The coordinator clears its alarm when a job ends, nodes clear theirs once their work is done, and all of them hibernate. A hibernated Durable Object becomes active again in under 200 ms, so WCOL does not keep objects warm: it gives the next job the same ones, and leaves hibernation to Cloudflare.

A container of the shared objects is kept for the next job (`node/kept-container.ts`). Once its output has been read, its process replaces itself (`POST /restart`), so no memory, spill or late request of one reducer reaches the next. An alarm stops it after `WCOL_CONTAINER_IDLE_SECONDS`. What the object must know of its container is in its storage, so it may hibernate meanwhile. The container of a job with its own objects is destroyed with its reducer.

A container's object is named `shared:{deploy}:a{attempt}:s{slot}` for jobs on the shared objects. It serves one job at a time, so a later job that comes to it ends what is left there of the one before. Nodes are not shared: each attempt has its own. Queries on reused nodes lost attempts on 2027-01-02, before edges waited for a plain call (`reach`), and reuse has not been measured since.

## Code layout

```text
rust/
  wcol-data/       batches, column views, dictionaries, masks, the catalog, the WCS wire
  wcol-predicate/  predicate compile and filter kernels
  wcol-snappy/     raw Snappy blocks, compressed and decompressed in the caller's buffers
  wcol-parquet/    the Sans-I/O scanner, the footer plan, the Parquet writer
  wcol-iceberg/    an Iceberg table's metadata: its columns, data files, deletes and appends
  wcol-delta/      a Delta Lake table's log: its columns, data files and deletes
  wcol-aggregate/  the group table, aggregates and sketches, the combiner, partial frames, spill
  wcol-exec/       the stream pool (transport), its tasks (scan, reduce, finalise, row sinks),
                   their programs, the kernels they call, and the Wasm exports (ffi)
  wcol-plan/       plan/sql_parser, plan/logical, plan/physical_plan, plan/job_plan
  wcol-host/       run_native: the native host, which runs a planned graph in one process
  wcol/            the bench and CLI binaries, queries over files, the end-to-end tests
  wcol-remote/     files in S3 and at URLs, read by ranges, for the wcol command and server
  wcol-athena/     Athena beside wcol-server: its client, and its API for its own clients
  wcol-request/    how long a server's request is wanted, and the memory its answer holds
  wcol-lake/       which files an Iceberg table of a catalog is of, for wcol-tables and wcol-server
  wcol-tables/     tables held open between queries, and opened for each one, for wcol-server
  wcol-cache/      blocks of files elsewhere kept on local disk, under S3-FIFO, for wcol-tables and wcol-server
  wcol-node-wasm, wcol-coordinator-wasm   the two cdylibs
  wcol-reducer-server/  the container reducer: a reducer alone on run_native, its edges over HTTP
  wcol-server/     SQL over files, here and elsewhere, and Iceberg tables, answered over HTTP on the native host
  wcol-http/       the HTTP/1.1 server of those two
  wcol-arrow/      wcol's answers as the arrow crates' record batches
  wcol-datafusion/ a WCOL query as a table of DataFusion's: a workspace of its own
  wcol-nodejs/     the Node.js add-on: wcol::query's typed rows as JavaScript values, and wcol::command
  wcol-python/     the Python extension module: wcol-arrow's record batches as a C stream, or as Python's values
  wcol-adbc/       an ADBC driver over a folder of Parquet files, a prototype
nodejs/            the `@wcol/node` npm package: the add-on's JavaScript, types, tests and packing
python/            the `wcol` Python package: the module's Python, types and tests
src/runtime/
  host/          Wasm loading and imports, stream pools, ports, R2 spill driver, the
                 in-process adapter
  coordinator/   plan dispatch, the graph runner and the job flow, run-time work claims,
                 attempt replay
src/browser/     the browser host: its profile, the query worker, the demo page
cloudflare/src/
  coordinator/   submit, plan, run (attempts, and the node adapter), finish and publish, live view
  node/          node DO, scans, reducers, container reducers
cloudflare/console/   the console page
```

The TypeScript runtime has three layers, each importing only those below it, which `tests/architecture.test.ts` checks: what the graph is (`src/runtime/execution-graph.ts`), a host that runs one task (`src/runtime/host`), and a coordinator that runs the graph (`src/runtime/coordinator`). A Cloudflare node is a host, so `cloudflare/src/node` imports no coordinator.

One runner (`src/runtime/coordinator/run-graph.ts`) runs every query graph, through one adapter per host. On Cloudflare the coordinator's own slot runs in process and every other slot on a node Durable Object; tests and the browser run every slot in process (`src/runtime/coordinator/in-process.ts`), each on its own Wasm instance. The job flow around it (`job-flow.ts`: a job's steps, each graph planned from what those before it gave, such as a subquery's values, a late read's picked rows or the table a CTE wrote, which the host keeps, then the answer) is shared too; attempts, recovery and publication are Cloudflare's alone. [crate-layout.md](crate-layout.md) gives each crate's responsibilities and the rules between them.

## Older design notes

The design notes under `docs/` and `rust/*/docs/` are dated records. Those written before the cut-over to one engine (December 2026) call the scanner, the reducer and their host "v2", and name crates that have since been merged or renamed: `wcol-engine` (deleted, the old engine), `wcol-engine-v2` (now `wcol-exec`), `wcol-reducer-v2` (now `wcol-aggregate`), `wcol-scanner-v2` (now `wcol-parquet`) and `wcol-reducer` (now `wcol-reducer-server`).

## Conventions

[AGENTS.md](../AGENTS.md) sets out the rules the code follows: a pure planning core with I/O at the edges, one implementation of each concept, explicit types, and bounded concurrency.
