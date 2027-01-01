# wcol-request

What bounds one request to a server: how long it is wanted, and the memory that its answer holds
until it is sent. It is a crate of its own because [`wcol-server`](../wcol-server) and
[`wcol-athena`](../wcol-athena) both answer requests and must share one limit. It is internal to
WCOL, is not published, and promises no stable interface.

## Where to start

- **`stop::Stop`** says whether a query is to stop, and why: it took too long, its client left, or
  it was cancelled. The first reason counts.
- **`stop::Watch`** watches over a query while it works, and sets the `Stop` in time.
- **`room::Room`** is the memory for answers. Each answer takes a `Share`, and gives it back once it
  has been sent. So slow readers cannot make the server hold more answers than it has room for.

It is built on [`wcol-data`](../wcol-data) and [`wcol-http`](../wcol-http).

## Tests

From `rust/`:

```sh
cargo test -p wcol-request
```
