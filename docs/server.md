# The query server

`wcol-server` answers SQL over HTTP. It reads Parquet and CSV files on its own machine, Parquet files in S3 and at URLs, and Iceberg tables in S3 or storage that speaks its protocol. A query may join any of them.

The [`wcol` command](command.md) opens its files anew for each query. The server keeps them open, with what it has read of their footers. On ClickBench's 100M rows on a laptop, five short queries took 8 to 15 ms less each than the command took.

It is new, and in no release yet. Build it from the repository:

```sh
cd rust && cargo build --release -p wcol-server
```

## Files

```sh
wcol-server --source hits=hits.parquet --source names=names.csv
curl localhost:8080/query -d 'SELECT COUNT(*) FROM hits'
```

`--source NAME=FILE,...` names a table and its files, as the command's does: Parquet files of one schema, or one CSV file. `--types COLUMN=TYPE,...` after it types that table's columns.

The server looks at each file every 5 s. One that was replaced is opened anew, and queries that are running finish on the old one. Replace a file by a rename. If it is written over in place, queries of it fail with status 503 until the server has looked again.

## Files in S3 and at URLs

```sh
wcol-server --source hits=https://example.com/hits.parquet --cache 20000000000 --cache-dir /mnt/ssd
```

`--source` also takes Parquet files in S3 and at URLs, named [as for the command](command.md#files-in-s3-and-at-urls), with the same settings for S3 and the same limits. Only who starts the server names files: a query reads the tables it is given, and no other address.

The first query to need a part of a file fetches it, and the server keeps it in [the cache](#the-cache). The server asks every 5 s whether each file changed, which is one small request a file. One that did is opened anew, and nothing kept of the old one is used for it. Until then, a query that needs a part of the old one that was not kept fails with status 503.

- **What tells that a file changed** is its size, its `ETag` and its `Last-Modified` time: it is another file if any of them differs. A file replaced by another of the same size, with its time kept or within the same second, is not seen as new where the server's `ETag` goes by size and time too, as nginx's does. Answers may then mix the old file with the new one until the server is restarted. Give a new file a new name where that may happen.
- **These requests go on when nobody asks anything**, about 520,000 a month for each file, and S3 bills them.
- **A site that says nothing** holds up no request for another. A query of its files keeps its turn, though, until its time limit: as many of those as `--at-once` leave none for others.
- **A site that cannot be reached for over 60 s** makes its tables fail with status 503, even where all that a query needs is in the cache, as they may have changed.

## The cache

Blocks of files in S3 and at URLs, those of Iceberg tables included, are kept on local disk. `--cache` says how much of it, and `--cache-dir` where. The folder must exist, as making it would hide that a disk is not mounted. A fast disk is best, and not one held in memory, such as `/tmp` on some Linux systems. When it is full, blocks that several queries read stay longest (S3-FIFO). If the disk fails to take a block, queries go on without it, and `/status` counts it under `unwritten`. A block that the disk takes and does not give back is fetched again, counted under `unread`, and its place on the disk is not used again until the server restarts.

The cache is empty after a restart, and its file goes with the process. Files on the server's own machine are read where they are. It keeps blocks of files, and no answers.

## Iceberg tables

```sh
WCOL_CATALOG_URI=https://catalog.example WCOL_CATALOG_TOKEN=... wcol-server --table orders=sales.orders
```

`--table NAME=NAMESPACE.TABLE` names a table of an Iceberg REST catalog. `WCOL_CATALOG_WAREHOUSE` gives its warehouse, if it needs one. S3 and its credentials are found as the AWS tools find them: `AWS_ACCESS_KEY_ID` and the variables beside it, a web identity, a container's role, or a profile of the shared files. The role of an EC2 machine is not used here. Without any, requests are not signed, which a public bucket allows.

The catalog is asked every 5 s for each table's current version, each table by itself, so one that is slow or cannot be reached holds up no other. An answer of the catalog's may take 15 s, and the first question to it is two. One of over 64 MiB is refused. The server keeps the tables' metadata and footers in memory, and blocks of their files in [the cache](#the-cache).

## Asking

| Request | |
|---|---|
| `POST /query` | The body is the SQL. The answer is the JSON that the command prints |
| `GET /health` | `ok` once queries are answered |
| `GET /status` | How long ago each table was looked at, and how many queries wait |

Status 503 means to ask again: the server is full, or a table could not be read just then. `server-timing` in an answer's headers says where its time went.

A query stops when its time limit passes, even while S3 says nothing, or when its client closes the connection. A connection to S3 that is just being opened is first waited for, which may take up to 5 s. While an answer is being [written to S3](athena.md) for Athena's API, the write that has begun, of 16 KiB, is first let end, which may take up to 15 s.

What is held for clients is bounded:

- The SQL is at most 1 MiB, and must arrive within 30 s.
- An answer is at most 64 MiB, or a 32nd of the memory if that is less. A larger one is refused.
- There is room for four answers of that size at once. A query whose answer finds no room gets status 503 at once. Answers of up to 64 KiB need none.
- A client has 5 minutes to read an answer, and may not stop reading for over 60 s.
- A client must keep its connection open both ways until it has its answer. One that closes the half it sends on looks as if it had left, and its query stops.

**There is no authentication**, and anyone who can reach the server can read its tables. It listens to its own machine alone unless `--listen` says otherwise. The container image listens on every address ([below](#in-a-container)).

**By name**: a request must be sent to an address, such as `127.0.0.1` or `10.0.0.7`, or to `localhost`. To ask the server by another name, give that with `--host`, such as `--host wcol.internal`. Otherwise it answers with status 403. This keeps web pages that somebody near the server has open from asking it, as a page may turn a name of its own into the server's address. A page is heard only if its own address is `localhost`, this machine's or one of `--host`. `/health` answers by any name.

With a query as its last argument, the server answers that one and ends. `--listen`, `--host`, `--at-once` and `--heavy` are for a server alone: their variables are then ignored.

## Settings

Each can be a flag, or be set in the environment. A flag goes first.

| Flag | Variable | If not given | |
|---|---|---|---|
| `--listen` | `WCOL_LISTEN` | `127.0.0.1:8080` | The address |
| `--host` | `WCOL_HOST` | none | Names by which clients may ask, separated by commas alone, without ports |
| `--dialect` | `WCOL_DIALECT` | `duckdb` | Whose SQL the queries are: `duckdb` or [`trino`](sql.md) |
| `--at-once` | `WCOL_AT_ONCE` | up to 4, by the memory | Queries that run at once, which share the memory equally |
| `--threads` | `WCOL_THREADS` | the machine's cores | Each query's threads |
| `--memory` | `WCOL_MEMORY` | most of the machine's, or the container's limit | Bytes for all queries that run at once. Answers are held beside it |
| `--heavy` | `WCOL_HEAVY` | 128 MiB | Bytes a query scans to be a heavy one |
| `--time-limit` | `WCOL_TIME_LIMIT` | 30 | Seconds a query may work, without the wait for its turn |
| `--row-cap` | `WCOL_ROW_CAP` | 100,000 | The most rows of an answer |
| `--cache` | `WCOL_CACHE` | 1 GiB | Bytes of disk for [the cache](#the-cache) |
| `--cache-dir` | `WCOL_CACHE_DIR` | `TMPDIR`, or `/tmp` | The folder on disk for the cache |

Without `--at-once`, up to 4 queries run at once: as many as have 28 MiB for each of their threads, and at least one. With 4 threads that is 2 queries in 512 MiB, 3 in 1 GiB and 4 in 2 GiB. With `--at-once` the server runs as many as you say, and a query that needs more than its part is refused. It does not start if that part is under 16 MiB, and says how many would fit.

Heavy queries run in the background, half as many at once, so that short ones stay fast beside them. On Linux they have all the cores while no short query runs, and leave half of them as soon as one begins. Elsewhere, as on a Mac, a heavy query has a quarter of the threads that a short one has.

The server learns that a query is heavy by planning it, and remembers the last 1,024 that were, by their text. One of those waits for its turn as a heavy one before it is planned again, so a crowd that repeats heavy queries, or asks them again after status 503, does not hold up the short ones.

This does not help a query's first time. If many people ask heavy queries that nobody asked before, short ones may wait up to 5 s for them to be planned, and may get status 503. The plans that wait take memory beside the queries' own: about 9 MB each for 100 columns of 1,000 row groups. A smaller `--at-once` gives each query more memory, and a larger `--heavy` lets more queries count as short.

What a query fetches ahead of its scans takes up to 64 MiB beside its part of the memory, which no limit counts.

If one person asks one query at a time, set `--at-once 1` and a large `--heavy`: each then has all the memory and threads.

A second or two after the last heavy query, the server gives the memory that queries freed back to the system. Until then it is kept for the next one. On Linux it goes back sooner, before a query begins, if that query might not have room beside it.

## In a container

Build the image from the root of the repository. It is not published anywhere yet:

```sh
docker build -f rust/wcol-server/Dockerfile -t wcol-server rust
```

```sh
docker run -p 127.0.0.1:8080:8080 -v /data:/data:ro wcol-server --source hits=/data/hits.parquet
```

An image built on an ARM machine runs on ARM only (Graviton), and one built on x86-64 on that. On x86-64 it needs a processor of 2013 or later.

- **Who can reach it**: in the image, `WCOL_LISTEN` is `0.0.0.0:8080`, every address of the container, and there is no authentication. `-p 127.0.0.1:8080:8080` lets only the host's own programs in, where `-p 8080:8080` lets in the host's whole network. Elsewhere, let only its clients reach the port, by a security group or a network policy, or put a proxy that authenticates before it.
- **Its name**: containers that ask it by a service's name, such as `http://wcol:8080`, need `-e WCOL_HOST=wcol`.
- **Disk**: the cache and what queries spill are under `/tmp`, unless `--cache-dir` puts the cache elsewhere. If the container's own disk is read-only, mount a volume there. Do not mount memory, as it would count towards the limit.
- **Health**: ECS and Kubernetes ignore the image's own health check, so give `GET /health` on port 8080 to the load balancer or the pod's probes. For a check that is a command, there is `/usr/local/bin/wcol-server --health`.
- **No shell**: the image has none, nor a package manager. `kubectl debug` can bring one beside it.
- **User**: it runs as user 10001, needs no privileges, and takes a read-only disk. Files it reads must be readable by that user.
- **Open files**: each connection is one, and a busy server may need about 2,000. It raises its own limit to 10,240, or as far as the system lets it (`ulimit -H -n`), and says so at the start if that may be too few.
- **Restarts**: it stops at once when told to, and the queries running then are lost.

## In front of Athena

With `--athena` the server also answers Amazon Athena's own API, and sends Athena what it does not answer itself: see [athena.md](athena.md).
