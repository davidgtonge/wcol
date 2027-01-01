# wcol-reducer-server

One reducer, served over HTTP. On Cloudflare, a `GROUP BY` with too many groups for a Durable Object
runs in a container, and this is the program in it. It is a crate of its own because it is a program
of its own, built small and static for that container. It is internal to WCOL and is not published.

It has no grouping code. It runs the reduce task of [`wcol-exec`](../wcol-exec) on
[`wcol-host`](../wcol-host), and only carries the task's streams over HTTP. One process runs one
reducer.

## Where to start

- **`src/main.rs`** lists the requests at its top: `POST /start` takes the reducer's program, `PUT
  /input/{i}` a scan's stream, and `GET /output` gives the result. `GET /status` says how it ended.
- **`src/protocol.rs`** decides what each request may do, without I/O.
- **`cloudflare/src/node/reducer-container.ts`** has the other end.

It is also built on [`wcol-http`](../wcol-http) and `wcol-data`. No other crate uses it.

## Build and test

From `rust/`:

```sh
cargo test -p wcol-reducer-server
```

From the root of the repository, `npm run build:reducer` builds the program for the container, in
Docker. `npm run build:native` builds it for this machine, which the TypeScript tests of container
reducers need.
