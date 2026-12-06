This article is about how I built an extremely memory constrained, distributed query engine that achieves Athena/Trino/BigQuery level performance while running purely serverless across different data centers on Cloudflare's Durable Objects.



The first time I used Athena felt magical. I could join tables with billions of rows, and get useful results back all within about 5 seconds.

Years later I discovered DuckDB, again magical. Just throw multi-gb parquet (or even CSV!) and it would give results back in no time.

I wanted to understand how these things work, and so I initially set myself this challenge:

Build a file format similar to Parquet, but simpler. And a basic query engine that can run the ClickBench queries in less than 100kb of WASM.

> **ClickBench** ([https://github.com/ClickHouse/ClickBench](https://github.com/ClickHouse/ClickBench)) is a great open benchmark with about 43 realistic queries and a dataset with 100 million rows.

I achieved this (well slightly over 100kb) and managed to beat DuckDB on a few queries! Write up [here](https://github.com/davidgtonge/wcol/blob/11b582e6f9d9608774fb8e98bc76c9459820c9c8/README.md). However while this was a fun experiment it's mainly a toy project without many practical use cases.

Recently I've been obsessed with efficiency and where possible full scale to zero. I like Cloudflare's Durable Object primitive as it gives me the low latency start-up/scale to 0 of a worker, BUT can store state and is individually addressable.

I decided to build on my 100kb wasm experiment with the following goal:

Can we achieve Athena (Trino) and BigQuery performance with purely serverless memory constrained Durable Objects

The result - it is possible to get within 2-3x of Athena with memory constrained Durable Objects, at a similar or lower cost, and its infinitely* scaleable! (infinite = unlimited budget and cloudflare having unlimited capacity).

I don't have unlimited cloud budget so the actual hosted version is not publically accessible but you can watch recorded runs replay in the console at [wcol-coordinator.rust-wasm.workers.dev](https://wcol-coordinator.rust-wasm.workers.dev), and the code is at [github.com/davidgtonge/wcol](https://github.com/davidgtonge/wcol).

The rest of this post goes into how I achieved this.

**The Curse of Rust Dependencies**

Now as someone who has done a load of JS, I can hardly complain about Rust crates vs NPM packages, but I'm going to anyway. The beauty of Rust is the strict compiler with proper type checking (not the false sense of security that you get from TS). BUT, it is very easy for a relatively simple Rust project to end up taking minutes to compile by the time you add a few dependencies. Something like Arrow is particularly bad. (Hattip to https://ninja.kunobi.com/kache which I've found better than https://github.com/mozilla/sccache for speeding up paralell (i.e. agentic) rust compilation). In addition a lot of Rust crates are not really made for WASM or a memory constrained environment. So given we are in the world of agents I feel I have full permission to ignore any shame in NIH and just build (prompt) everything from scratch.

This meant:

1. A zero-allocation Thrift parser (now on crates.io as [compact-parquet-thrift](https://crates.io/crates/compact-parquet-thrift)). The usual route deserialises the whole Parquet footer into a tree of objects; this one walks the footer's bytes in place and keeps only what the query needs.
2. A streaming Parquet page reader. Pages are decoded as the bytes arrive from R2 range requests, in a fixed amount of memory, so a scan never holds a whole column chunk.
3. A JS-Wasm stream pool. Memory bounded (and efficient) handling of 100+ streams between JS and WASM with back pressure. 
4. A SQL parser. I managed to get DataFusion down to a reasonable size, but got sick of the slow iteration and so opted to use my 1000 LOC custom parser for experiments, with the ability to swap in DataFusion later.
5. WCS, a small wire format for raw and aggregated data that moves between Durable Objects with a fixed frame size of 64kb.

Claude created some good interactive walk throughs of these [here](https://davidgtonge.github.io/wcol/) (and one for the Thrift and Parquet layer [here](https://davidgtonge.github.io/compact-parquet-thrift/)).

But let me walk you through the high level architecture first and then data flow with trade offs.

Architecture

The system is built around a few core principles:

1. Instead of distributing work to threads or networked nodes, a Durable Object is the compute primitive used. We separate Scans, Reducers, Finalizers, Coordinators all into different Durable Objects.
2. Communication happens via RPC streams - Cloudflare provides the ability for us to open up low latency TCP streams between these DOs (this is one of the main benefits of DOs vs standard Workers - I only want a single instance of a given "reducer", I don't want 10 scanners speaking to 10 instances of the same reducer)
3. Tight memory accounting - each DO can get up to 128 MB, BUT may end up sharing an isolate with another DO and so in practice 64 MB is the ceiling we aim for.
4. Where memory growth is inevitable (reducer hash tables), the query planner aims to keep memory needed to < 32 MB per DO, BUT where this is missed (i.e. skewed distributions) we spill to R2 (initially I wanted to spill to the DO's sqlite, but its insanely expensive!). When the planner estimates more group state than the Durable Object reducers can hold between them (128 reducers × 16 MB), it runs the reducers in Cloudflare Containers instead, which have more memory and a local disk to spill to.
5. To stay on top of memory budgets communication between DOs is via 64kb frames in a new WCS format that supports raw data as well as aggregates. 

So how does it work

A query is submitted to the co-ordinator which parses, creates a logical plan, reads the parquet footer(s) and creates a physical plan. The physical plan is a graph of Scan, Reduce and Finalise nodes (todo: add link to explainer). Durable objects are initialised with the graph and their particular job. Because durable objects are addressable a scan node can create connections to reducer nodes, and reducer nodes can create connections to finaliser node (normally the same node as the coordinator).

Each Scan node receives R2 ranges to read (we do some clever coalescing to optimise the number of ranges to read), and it performs filtering and projection and then sends frames to up to 100 reducers. Each reducer receives streams from up to 100 scanners, processes and builds up its hash table - this is the same mechanism for global sort, join, group by, top K, etc. If the hash table breaches the memory limit it is sorted and streamed to R2. This can happen multiple times, so for a really bad skew we could need up to 10 x 32mb sorted hash table partials on R2. Once all Scan streams have been received the Reducer then reads the 10 parallel sorted hash table partials in parallel, joins and emits to the finaliser. For TopK queries - Reducers only need to emit their local TopK, which reduces the data sent significantly.

There isn't much more than that, the hardest parts are managing memory and reliable streaming. However when it works its beautiful and a lot more visible than a standard multi-core threaded query engine.

Scaling? To keep reliability I limited input and output streams to maximum 100. This means that if we need 1000 reducers to speed up a really big query we will need to put 100 routers between the reducers and the scanners. The routers take hash % 100 each and then route to their assigned reducers hash % 10.




A few unexpected gotchas I found while developing:

1. Big difference between hibernated DO startup and new DO startup (obvious in retrospect, but I assumed it would be 10-20ms difference, whereas in reality hibernated DOs can start in about 120ms, whereas fresh DOs were more like 300ms.
2. CPU allocation per DO is not uniform - this could be expected, but I thought it would be random, whereas in reality I had some DO's that consistently had demonstrably slower CPU performance than the rest or which always ended up sharing V8 Isolates.

Cost and Performance

Here are the results from some of the Clickbench Queries. 

| Query | What it does | WCOL (s) | Athena hot (s) | WCOL ÷ Athena |
|---|---|---:|---:|---:|
| Q0 | Count every row | 2.1 | 1.16 | 1.8× |
| Q2 | Sum, count and average | 3.5 | 1.64 | 2.2× |
| Q8 | Regions by distinct users | 16.9 | 1.89 | 8.9× |
| Q13 | Search phrases by distinct users | 7.1 | 2.68 | 2.7× |
| Q20 | Count URLs containing "google" | 7.7 | 1.95 | 4.0× |
| Q23 | First ten "google" hits, every column | 20.2 | 3.83 | 5.3× |
| Q29 | Ninety sums over one column | 3.5 | 3.99 | 0.9× |
| Q32 | Top watch and client IP pairs | 7.0 | 2.96 | 2.4× |
| Q33 | Most viewed URLs | 11.1 | 2.68 | 4.2× |

You can see that


Across the 32 queries both systems ran, the geometric mean is 2.7× Athena's hot time (202.1 s in total against 67.3 s), and 28 of 33 finish in under 10 seconds. We are faster on Q6 and Q29. The slowest are the big group-bys and distinct counts, which wait 3 to 6 seconds for their container reducers to start, and Q23, which finds its ten rows first and then reads all 105 columns back for just those rows. Times move by 2 to 3 seconds from run to run, mostly with how long the containers take to start: Q8 took 16.9 s in this run and between 7 and 11 s in others the same day. Q24 returned a different ten rows from DuckDB; it orders by `EventTime` alone, so rows tied at the cut-off can legitimately differ, but I haven't confirmed that. We don’t run the other ten ClickBench queries yet.

Cost, from an earlier run on 2026-11-22 with all reducers on Durable Objects (the container path isn’t costed yet), as estimates from list prices rather than a bill: Durable Object duration, R2 reads, and R2 writes for spill on our side; $5 per TB scanned for Athena. On the 17 queries where we recorded the bytes read, WCOL comes to about $0.040 against about $0.057 for Athena (0.7×). Durable Object time is about half of our cost and spill writes most of the rest. Five of the 17 cost more than Athena, all big group-bys or distinct counts (Q4, Q8, Q9, Q15, Q32, up to 1.7×); the rest cost less, down to 0.2× (Q40, Q41).

## Hash Exchange and Spill

While we can write memory efficient code with streaming and strict rules around allocation, some queries or analysis problems just require a lot of data in memory. For example grouping, sorting, joining. There are 2 approaches implemented in WCOL, both are standard approaches used in many engines, but how they work with Durable Objects is slightly different.

The first is a hash exchange. Because we have separate scanner reading the data, we can get those scanners to speak to multiple reducers, and we send to a reducer by hashing the group keys (or sort range, or join keys). So if we are grouping 1 billion events by 1 million users, we need to have a million users in memory as we stream the billion events through the system. The approach here is to hash the million users such that we can divide the million users up among X reducers. e.g. with 100 reducers each reducer only needs to deal with 10,000 users. Essentially we end up with a partitioned hash map of transactions by user, but partitioning allows it to be split across hundreds of durable objects.

Now, if data is evenly distributed our planner can ensure that each reducer can execute a full query within its limited memory budget. However real data is seldom evenly distributed and therefore we are likely to get some reducers that end up with more data than they can fit in memory. While our planner tries to avoid this happening we need to deal with it when it happens. The approach here is to "spill to disk". This is standard practice for query engines, however Durable Objects don't have a disk. I experimented with using the SQlite attached to each Durable Object, this worked but was super expensive - and the aim of this work is to be cheap! So I ended up spilling to R2.

How does this work. I tried a few approaches, but the simplest one was:

1. Have a fixed size hash
2. Once it reaches its max size, stop processing incoming streams
3. Sort the hash and stream to R2
4. Start a new hash and start processing incoming streams again

This may repeat multiple times so for a given query we could end up with several partial sorted hashmaps written to R2. Once incoming streams are finished and all the data has been received, we then stream all the partial hashmaps back from R2, because they are sorted we can join matching hash keys and output to the finalizer without needing to have the full hashmap in memory.

This slows the system down and so we try and avoid it where possible, but it makes the system robust (and able to operate on these memory constrained compute instances).

## WCS: the wire format

Every stream between Durable Objects (scan to reducer, reducer to finaliser, and to the container reducers) is a sequence of WCS frames: a 32-byte header and at most 64kb of data. There are four kinds of frame:

1. A batch of rows, in the engine's own columnar layout, so nothing is converted on the way in or out.
2. A partial aggregate, so a scan sends its running counts, sums or distinct sets for a slice of the groups rather than its rows.
3. A dictionary, sent once per column before the batches that use it, so strings cross the network as small integer ids, just as they sat in the Parquet file.
4. An end marker, so a connection that drops never looks like a stream that finished.

The size cap is what makes the memory accounting work. A frame over 64kb can't be encoded, so a reducer reading from 32 scans always knows the most it can be holding per input, and back pressure works one frame at a time.

Why not Arrow IPC? It would work, and it's what I'd use if other tools needed to read these streams. But Arrow lets a batch be any size, and I needed a hard cap on every frame to keep memory predictable in a 128 MB isolate. Arrow would also have meant converting the engine's batches at every hop, and pulling the Arrow crates into a Wasm module I was trying to keep small.

Interesting problems that were solved

1. Efficient R2 range requests
2. [TODO]
