# wcol-athena

Puts Amazon Athena beside a query server. The server answers the queries that it can, and Athena
answers the rest. It also answers Athena's own API, so that a client of Athena's needs only another
address. It is a crate of its own because it has no engine: it can be tested with anything that
answers SQL. It is internal to WCOL, is not published, and promises no stable interface.

It has never run in a real AWS account, only beside stand-ins.
[docs/athena.md](../../docs/athena.md) says how to start it, what it costs and which permissions it
needs.

## Where to start

- **`Here`** is all that it knows of the server: a trait that answers SQL, or says why it does not.
- **`Beside`** hands queries to Athena and counts them, and answers Athena's API (`src/api.rs`).
- **`Athena`** (`src/client.rs`) is the client that starts a query there and waits for its end.

It is built on [`wcol-remote`](../wcol-remote), [`wcol-request`](../wcol-request),
[`wcol-http`](../wcol-http), [`wcol-plan`](../wcol-plan) and `wcol-data`. Only
[`wcol-server`](../wcol-server) uses it, when it is started with `--athena`.

## Tests

From `rust/`:

```sh
cargo test -p wcol-athena
```

They need no AWS account: `tests/fake/` stands in for it.
