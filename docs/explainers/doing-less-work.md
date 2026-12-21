# Making a SQL engine faster by doing less work

For the last few months I've been building WCOL, a columnar SQL engine in Rust. The same engine runs natively, in WebAssembly, and spread across many small workers on Cloudflare.

One constraint shaped everything else: a worker should be able to run in tens of megabytes. So memory accounting, streaming execution and spilling to external storage had to be part of the design from the start, not added later.

Recently I've been working on native speed, with DuckDB as the reference. DuckDB is exceptionally good at analytical queries. Getting close to it without giving up WCOL's execution model has been a good engineering problem.

Most of the big gains didn't come from clever algorithms or hand-written SIMD. They came from doing less work, moving fewer bytes and deleting code.

## Measure instructions, not just milliseconds

At first we tuned against wall-clock time and sampling profiles. Those tell you *where* time goes, but not always *why*. Is the processor waiting for memory? Running too many instructions? Is parallelism adding work? Are we out of memory bandwidth?

A 24-core Intel Xeon machine on Google Cloud let us look at this properly. For each query we recorded:

- instructions retired per input row
- instructions per cycle (IPC)
- how both change from 2 to 24 cores
- bytes of intermediate data produced
- memory used, and bytes spilled

One result changed the direction of the work. On ClickBench Q32, a high-cardinality `GROUP BY` over two integer columns, WCOL retired about **3,400 instructions per input row. DuckDB retired about 1,050.**

But WCOL's IPC was *higher*: about 3.3 against DuckDB's 1.9.

The processor wasn't stalling on our code. It was running it efficiently. We were just asking it to run three times as much.

The same was true across the heavy queries, and the ratio didn't change between 4 and 48 vCPUs. The gap was per-core work, not scaling. That ruled out the things I might have tried next, like scheduling, prefetching or allocator tuning. The question became: what are those extra instructions doing?

## Bigger hash tables aren't necessarily faster

Hash aggregation was our biggest problem.

The first design was conventional. Each reducer kept a hash table, grew it as needed, and when its memory ran out it sorted the table and spilled it. At the end it merged the sorted runs.

The natural assumption is that more memory means less spilling, so it should be faster. The benchmarks didn't consistently agree.

A bigger table eventually outgrows the processor's caches, so each insert or lookup is more likely to touch distant memory. For high-cardinality grouping, where nearly every row creates a new group, we were paying for a large table and getting little back from it. In one captured workload, receive time went from 240 ms to 332 ms to 630 ms as the table grew from 157k to 377k to 754k groups.

So we captured real reducer inputs and replayed them through alternatives:

1. Keep the active hash table small.
2. When it fills, split its contents into partitions by hash.
3. Keep those partition blocks in memory while the budget allows.
4. Spill them to storage when it doesn't.
5. At the end, rebuild one partition at a time in a small table.

This sometimes does more work, but the work has much better locality. Across six captured workloads it beat sort-and-merge by between 22% and 50%.

The lesson: the memory you have and the best size for your active data structure are two different numbers. Spend the extra memory on keeping spilled partitions in RAM, not on a bigger table.

## Spilling doesn't need sorting

The old spill path sorted every table before writing it out, then merged the sorted runs at the end. That worked, but the query never asked for sorted output.

Hash aggregation needs one thing: equal keys must end up at the same aggregate state. Partitioning by hash gives you that without sorting anything.

Once partitioned spill was in, we deleted the spill sort, the sorted-run bookkeeping and the merge heap. Blocks kept in memory and blocks written to disk now share one representation.

This is one of my favourite changes. It made things faster and removed code.

## Make each group smaller

Next we looked at how many bytes one aggregate group costs.

Q32 groups almost 100 million rows by two integer columns, and almost every group holds exactly one row. Our original layout needed about **113.5 bytes per group**, counting sort overhead.

Looking at what was actually in those bytes:

- null masks for columns that can't be null
- 8-byte slots for 4-byte integers
- several counts that were nearly always 1
- 128-bit sums holding tiny integers
- offsets for fixed-width keys

We prototyped tightly packed keys, plus aggregate columns that widen on their own. A count starts as an 8-bit integer. When a value no longer fits, the *whole column* widens to 16 bits, then 32, then 64.

Widening a whole column keeps the hot loop simple: each aggregate column is always one contiguous array of one known type, with no per-value tag to check.

The prototype needed **26.7 bytes per group** on the same accounting, a 76% reduction.

Smaller groups mean more than lower memory use. They mean fewer cache lines touched, less memory traffic, smaller spill files and fewer rebuilds.

## Don't aggregate when it achieves nothing

In a distributed engine, aggregating locally before sending data on is normally a win. If a scanner reads a million rows and finds a hundred distinct keys, it sends a hundred groups instead of a million rows.

But if those million rows hold nearly a million distinct keys, local aggregation is almost pure overhead. We were paying for a hash lookup and insert, only to send the same information to another hash table.

So the scanner now watches how much it is actually reducing. When the reduction drops low enough, it stops trying and forwards rows directly.

Profiling exact `COUNT(DISTINCT)` queries showed something similar. On Q4 and Q8 about 78% of rows repeated the previous row's key. Of the rest, only about 1.5% found an existing entry in the local table. A cheap check for "same key as the last row" captured most of the benefit, without consulting a large table at all.

We'd also built a small cache for dictionary-encoded keys. It turned out to resolve about 0.1% of rows beyond what the run check already caught. Deleting it made one string-heavy query 11% faster.

Sometimes the better data structure is no data structure.

## Columnar storage doesn't guarantee columnar execution

Then came a profile I found genuinely embarrassing.

WCOL reads Parquet in columnar batches. Its aggregate states live in columns. It has batch aggregation kernels. But *between* those stages, it was doing a lot of work one row at a time.

We ran Q32 (`GROUP BY` two integers, with a count, a sum and an average) under Cachegrind on a 2-million-row sample. The scanner alone retired about 3,100 instructions per row, to process 15 bytes of logical input per row.

| Scanner work | Instructions per row |
|---|---|
| Extracting, serialising and hashing keys | 1,295 |
| Writing frames | 1,009 |
| Building one-row partial aggregate states | 475 |

Each value was pulled out of a typed column into a generic representation. Keys were serialised, then the serialised bytes were hashed. A partial aggregate state was built for every row, then serialised into a frame. The reducer received the frame and repacked the keys into its own layout.

None of the algorithms were complicated. The cost was in the *interfaces* between them.

Every forwarded row became **88 bytes**: 56 bytes of aggregate state, an 8-byte hash, a 4-byte key offset and a 20-byte canonical key. That's from 15 bytes of input. And even when the scanner had *bypassed* local aggregation, it still built full aggregate states for rows that had never been aggregated with anything.

## Keep data in batches

The redesign follows three rules:

1. **A key's hash is a function of its values**, not of its serialised bytes.
2. **A key has one physical layout**, from scanner to reducer to spill.
3. **Raw values travel as raw values, and aggregate states travel as aggregate states.**

Take a batch of 4,096 rows with two integer key columns. Instead of building a generic key per row and hashing it, we fold each typed column into an array of hashes:

```
hashes = initialise_hashes()
for each key column:
    fold_column_into_hashes(column, hashes)
finalise_hashes(hashes)
```

These loops are simple enough for the compiler to vectorise. The hashes pick each row's reducer, and the original columns are gathered straight into outgoing frames.

The reducer receives packed keys, their hashes and the raw input columns. It finds or inserts the groups for the whole batch, then applies the same typed update kernels a local aggregation would use. A scanner that *did* aggregate sends states instead, and the reducer folds those with its merge kernels.

That leaves one lookup and two kinds of fold:

```
group(keys, hashes)
update(groups, raw_columns)
merge(groups, aggregate_columns)
```

For Q32, a raw-value row is a 12-byte packed key, an 8-byte hash and 8 bytes of values (two 4-byte columns; `COUNT(*)` reads nothing): 28 bytes instead of 88. Over 100 million rows, that's about 6 GB of intermediate data that is never built, copied or sent.

The first two steps, column-wise hashing and one packed key layout, are now built. On the same Cachegrind sample, Q32 went from 5,615 to 4,200 instructions per row for the whole query. Scanner key handling alone fell from about 1,680 to 440. On the full 100-million-row dataset at a 2 GiB budget, early A/B runs show the integer-keyed aggregations 10–21% faster.

Raw-value frames have since shipped (`rust/wcol-aggregate/docs/native-frames.md`); their effect on Q32 is not measured here.

## Hash once

Hashing is work that quietly piles up. One key can pass through:

- scanner-side aggregation
- routing to a reducer
- the reducer's table lookup
- spill partitioning
- partition rebuilds

If every stage hashes the key again, we pay repeatedly for something we already know. So we compute one canonical hash and carry it with the key. Different bits of it drive routing, table indexing and spill partitioning.

Keys are still compared for equality when it matters. A hash is not an identifier.

Carrying the hash pays most for variable-length string keys, where hashing is expensive. Storing each group's hash also made table growth for string keys 7–14% faster, because a resize no longer rehashes anything.

## Don't move memory you don't have to

A lot of the work was simply following bytes between components.

Were we copying a Parquet page because the next stage wanted ownership? Materialising strings that could have been borrowed? Building a staging buffer only to copy it into a transport buffer?

We added borrowed batch views, kept dictionary encoding for longer, and moved buffer ownership between native tasks instead of copying. On the native host a buffer moves between threads without its contents being touched.

The WebAssembly host has different constraints, especially at the JavaScript boundary, but the engine doesn't need to know about them.

The rule: change a representation only when the computation needs it, never just because data crosses an abstraction boundary.

## Memory accounting as a design tool

Because WCOL was built for constrained workers, memory has always been explicit. Each task has a minimum. Any more must be granted by the host. A task that can't grow must make progress within what it has, or spill.

That's harder than allocating freely and measuring afterwards. But it exposes bad decisions quickly.

At one point, buffers used *only* for spilling were taking about 1.2 GiB of a 2 GiB budget, mostly before any spill happened. Allocating them on demand gave the aggregation tables far more room.

We also found spill metadata that grew with the number of spills. Each entry was small, but it broke the bounded-memory guarantee, so the spill index was redesigned to be bounded regardless of how many spills occur. We now test accounting adversarially: thousands of spills, and memory requests refused over and over.

The payoff shows when memory is tight. On the Xeon machine with a 2 GiB budget, WCOL ran 29 ClickBench queries in 10.2 seconds against DuckDB's 27.7. With 8 GiB or more, DuckDB is faster.

## Parallelism shouldn't add work

WCOL runs the same resumable tasks on every host. The native host schedules them across threads; the distributed host schedules them across separate machines. Could a model built for distribution also be efficient on one machine?

We measured from 2 to 24 cores. The work per row barely moved: the number of partial aggregates was the same at 4 cores as at 24. CPU time per query did rise, by 43% from 4 to 24 cores, but the counters put most of that down to lower all-core clock speeds. DuckDB's rose 29% on the same machine.

The distinction matters. A query can get faster with more cores while getting less efficient. Parallelism should give you more hardware for the *same* computation, not a bigger computation.

## Less code

Alongside the performance work, I've been deliberately shrinking the engine. Production Rust went from **64,243 lines to 37,149**. (It has since grown to 59,014 as `npm run loc` counts it at `99aef72`, with joins, window functions and other new features.)

Most of that came from removing an older execution engine and merging duplicated representations. But the process showed how much accidental complexity had built up. Several representations each of predicates, keys, aggregate states and plans weren't only a maintenance burden. Every boundary between them meant a conversion, often a copy, and occasionally a wrong answer.

A smaller codebase isn't automatically faster, and line count is a poor target on its own. But when two components do essentially the same thing, removing one can cut both the maintenance cost and the runtime cost.

Sometimes the best optimisation is deleting the code.

## Where we are now

WCOL now runs all 43 ClickBench queries. On GitHub CI's 4-vCPU runners over the full 100-million-row file, it took 0.62× DuckDB 2.0.1's time on x86-64 and 0.58× on arm64 across them (geometric mean, `bench.yml` run 50862845515 at `99aef72`).

On the 24-core Xeon with 8 GiB, at `a2a62a3`, the gap was 21–41% depending on core count. Instructions per row are still higher than DuckDB's on the heaviest queries, and Q32 still inserts most of its groups twice, which is the largest single item left.

These numbers come from different machines and aren't directly comparable.

There's more to do. But the profiles now say clearly where the remaining work is, and it looks like implementation overhead rather than a limit of the architecture.

## What I've learned

If I started again, I'd count instructions and intermediate bytes from day one.

I'd also be much more suspicious of generic representations in hot code, especially where data is converted just to pass through an interface.

The principles I keep returning to:

- Dispatch on types outside hot loops.
- Keep data in typed batches for as long as possible.
- Size active data structures for the cache, not for the RAM you have.
- Keep values at their physical widths.
- Don't build intermediate state that does no useful work.
- Compute things once and carry them through.
- Make memory use explicit.
- Delete redundant representations and execution paths.
- Measure every change on real workloads.

SIMD, parallelism and clever algorithms all matter. But before making an operation faster, ask whether it needs to happen at all.

The fastest instruction is the one you never execute.

[WCOL on GitHub](https://github.com/davidgtonge/wcol)

<!--
CHARTS (all from measured data except where noted)
1. Q32 instructions per row, Xeon, 4 workers: WCOL 3,408 vs DuckDB ~1,050 (a2a62a3 rerun).
2. Bytes per group, Q32 shape: 113.5 -> 26.7 (prototype C).
3. Forwarded row, Q32: 88 B -> 28 B (raw-value frame; shipped, see rust/wcol-aggregate/docs/native-frames.md; not measured here).
4. Q32 instructions per row, Cachegrind 2M rows: 5,615 -> 4,200 (batch phase 1, measured).
5. Production Rust lines: 64,243 -> 37,149 (59,014 at 99aef72 by npm run loc).
6. Optional: receive time vs table size (157k/377k/754k groups: 240/332/630 ms).

BEFORE PUBLISHING
- Rerun benchmarks on pushed commits; replace "early A/B" with final numbers.
- Confirm DuckDB Q32 instr/row on the a2a62a3 run (1,052 on the first run, "flat" on the rerun).
- Add cache-miss counters where the platform exposes them (C4N perf had none).
-->
