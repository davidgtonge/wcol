# In front of Athena

`wcol-server` can stand in front of Amazon Athena. It answers Athena's own API, so a client needs only another address. It runs the queries it can on its own machine, and Athena runs the rest.

**It is not ready for AWS.** Its requests to Athena are not signed yet, it does not read the Glue catalog, and the `wcol-server` command has no option that turns this on. It has run beside a stand-in for Athena, with the `aws` command and in tests, and never beside Athena itself.

## Pointing a client at it

- The AWS command and current AWS SDKs: `AWS_ENDPOINT_URL_ATHENA=http://address:8080`.
- Athena's JDBC driver 3: `AthenaEndpoint`. The driver has not been tried.

QuickSight has no such setting.

## What happens to a query

1. `StartQueryExecution` waits up to 2 s for the query to end. Most clients ask after a query only every second or so, and this way hear at once.
2. A query that ran here has a name of ours. `GetQueryExecution`, `BatchGetQueryExecution`, `GetQueryResults` and `StopQueryExecution` know it. Its `DataScannedInBytes` is 0, as Athena scanned nothing.
3. A query that cannot run here starts in Athena, with the client's own request. The client is told Athena's name for it, and what it asks after that goes to Athena as it is. If the client has our name already, its questions go to Athena under Athena's.
4. Every other operation, such as `ListDatabases`, goes to Athena.

A query goes to Athena if WCOL refuses it or fails, if no turn is free, or if it takes longer than its time limit. So does one:

- of another database or catalog, or with no database
- with `ExecutionParameters`
- whose answer has more rows than `--row-cap`, or over 64 MiB
- with a `SUM` of integers past 64 bits, which fails in Athena, or a column of a type that is not given here, such as `UUID`
- whose workgroup is disabled, has its answers encrypted by the client (`CSE_KMS`), or has no place for them

The server prints the reason for each.

## Where answers go

An answer is written to S3 as Athena would write it, as `<query>.csv`, since some clients read it there. The workgroup and the request say where, how it is encrypted and who owns it, by Athena's rules. If it cannot be written, Athena runs the query. If the workgroup keeps its answers in Athena, nothing is written.

An answer is also kept in memory for `GetQueryResults`: up to 256 MiB of them and 10,000 queries, the oldest gone first.

## Who may ask

**Anyone who can reach the server asks as the server.** Clients sign their requests, but only AWS can check a signature, so none is checked. Keep it on a private network.

## What differs from Athena

- `ListQueryExecutions` and `GetQueryRuntimeStatistics` do not know the queries that ran here.
- There is no `.csv.metadata` file beside the answer.
- A sum of two `INTEGER` columns is said to be a `bigint`.
- The streaming API, which the drivers may use on port 444, is not there. The drivers can read from S3 or by `GetQueryResults` instead (`ResultFetcher`).
