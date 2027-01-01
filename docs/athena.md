# Athena accelerator

[`wcol-server`](server.md) can stand in front of Amazon Athena. It answers Athena's own API, so a client needs only another address. It runs the queries it can on its own machine, and Athena runs the rest.

**It has never run in a real AWS account.** It has run beside stand-ins for Athena, Glue, S3 and a role's keys. Its signatures for Athena and Glue match those of the `aws` command.

Athena charges by default for the data that a query scans. It scans nothing for a query that runs here.

- **Which queries run here:** those over the Iceberg tables of one Glue database, if WCOL can run them. [What happens to a query](#what-happens-to-a-query) says which go to Athena.
- **What it needs:** a machine or a container in your network, and [a role](#its-role) that reads your tables.
- **What it does not do:** check who asks. [Who may ask](#who-may-ask) says how to keep it private.

## Starting it

[Build the server](server.md) first, as no release has it yet. Then name the database:

```sh
AWS_REGION=eu-west-1 wcol-server --athena sales --listen 0.0.0.0:8080
```

It answers for the Iceberg tables of one database of the Glue catalog, here `sales`. There is no list of tables to give. The first query of a table goes to Athena while the server reads where the table is, and later ones run here. After an hour in which no query names a table, it is forgotten.

At the start the server asks Glue for the database, so a wrong role, region or name shows at once. The region is `us-east-1` if nothing says another.

### In a container

[Build the image](server.md#in-a-container). It needs one setting, the database:

```sh
docker run -p 8080:8080 -e AWS_REGION=eu-west-1 -e WCOL_ATHENA=sales wcol-server
```

[The server's other settings](server.md#settings) apply here too, but `--dialect` is `trino`. A query that takes longer than `--time-limit`, or whose answer has more rows than `--row-cap`, goes to Athena.

On ECS and Kubernetes, besides [what holds for any container of it](server.md#in-a-container):

- **Its role**: the task role on ECS, or the service account's on EKS.
- **Copies**: run one. Only the copy that ran a query knows it, so a client whose next request reached another would be told there is no such query.
- **Its name**: clients that ask it by a name need that in `WCOL_HOST` ([why](server.md#asking)).
- **Restarts**: answers not yet fetched are lost too.

### Its role

The server finds its credentials as the AWS tools do, in this order:

1. `AWS_ACCESS_KEY_ID` and the variables beside it
2. a web identity (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`), as EKS gives service accounts
3. an access key in the profile of the shared files
4. the container's role, on ECS or by EKS Pod Identity
5. the role of the EC2 machine. In a container there, the machine's metadata hop limit must be 2

A role's keys are replaced 5 minutes before they end.

The role needs these permissions. Name your own tables, buckets and workgroups in place of `*` where you can:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": ["glue:GetDatabase", "glue:GetTable"], "Resource": "*" },
    { "Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::your-tables/*" },
    { "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": "arn:aws:s3:::your-query-results/*" }
  ]
}
```

It also needs all that your clients do in Athena now, as Athena sees the server's role and not theirs. That includes `athena:GetWorkGroup`, the operations your tools use, and what Athena itself needs of Glue and S3. Files encrypted with a KMS key need `kms:Decrypt`, and results `kms:GenerateDataKey`.

### What it costs in Glue

The server asks Glue after each table it knows every 5 s, so an answer can be that much older than Athena's. That is about 520,000 requests a month for each table in use. AWS charges about $1 for each million after the first million of the month.

## Pointing a client at it

- The AWS command and current AWS SDKs: `AWS_ENDPOINT_URL_ATHENA=http://address:8080`.
- Athena's JDBC driver 3: `AthenaEndpoint`. The driver has not been tried.

QuickSight has no such setting.

## What happens to a query

1. `StartQueryExecution` waits up to 2 s for the query to end. Most clients ask after a query only every second or so, and this way hear at once.
2. A query that ran here has a name of ours. `GetQueryExecution`, `BatchGetQueryExecution`, `GetQueryResults` and `StopQueryExecution` know it. Its `DataScannedInBytes` is 0, as Athena scanned nothing.
3. A query that cannot run here starts in Athena, with the client's own request. The client is told Athena's name for it, and what it asks after that goes to Athena as it is. If the client has our name already, its questions go to Athena under Athena's.
4. Every other operation, such as `ListDatabases`, goes to Athena.
5. If Athena is too busy to start a query, the server asks it again a few times, and then tells the client: after about 61 s at most, as each of four attempts may take 15 s. A client that asks once more with the same `ClientRequestToken` starts the query anew. The same token with another request is an error, as in Athena.

AWS's own SDKs and command send a token with every query they start. **A client that sends none must not repeat a write**, such as an `INSERT`: each request then starts another query, as in Athena.

If Athena starts a query and the server does not hear so, and the client asks again, the query may be answered here the second time. The one in Athena then runs to its end, and is paid for.

A query goes to Athena if WCOL refuses it or fails, if it is the first of its table, if no turn is free, or if it takes longer than its time limit. So does one:

- of another database or catalog, or with no database
- that names a table of another database
- of a table that is not Iceberg, or that Lake Formation governs, since its rules may hide rows or columns
- with `ExecutionParameters`
- longer than Athena takes, 262,144 characters
- with a token that is not of 32 to 128 characters, which Athena refuses
- whose answer has more rows than `--row-cap`, or needs over 64 MiB of memory, or a 32nd of the server's if that is less
- with a `SUM` of integers past 64 bits, which fails in Athena, or a column of a type that is not given here, such as `UUID`
- whose workgroup is disabled, has its answers encrypted by the client (`CSE_KMS`), or has no place for them

The server prints the reason for each.

`POST /query` answers here too, and hands on the same queries. There, a query whose answer is [over the limit](server.md#asking) gets status 400, and one whose answer finds no room 503. Neither is sent to Athena, whose answer would be held to the same and be paid for. A client that starts one by Athena's API can fetch the answer from Athena, so there it goes to Athena. A query with a subquery whose rows are over the limit goes to Athena too, as its own answer may be small. A query that `/query` hands on for another reason is paid for even if there is then no room for Athena's answer, as its size is not known before it has run.

Such a query is stopped in Athena when its client leaves, and also when Athena does not answer the server about it, as the client is then told to ask again. The server asks Athena up to four times to stop it, for about a minute at most, and prints a line if that fails: the query may then run to its end, and be paid for. A server that is told to end does so at once, and leaves its queries in Athena to run.

A table may be named alone, with its database, or with its catalog too: `orders`, `"sales"."orders"` and `"AwsDataCatalog"."sales"."orders"` are the same, in any case. A `WITH` query may have a table's name: with its database, as in `WITH orders AS (SELECT * FROM sales.orders)`, it is the table.

## Where answers go

An answer is written to S3 as Athena would write it, as `<query>.csv`, since some clients read it there. The workgroup and the request say where, how it is encrypted and who owns it, by Athena's rules. If it cannot be written, Athena runs the query. If the workgroup keeps its answers in Athena, nothing is written.

A request that is not as Athena's own model has it, with a list where a name belongs say, is refused with `InvalidRequestException` and not sent on.

What is sent of answers has [room for four of the largest](server.md#asking) at once. A client that finds none is told `TooManyRequestsException`, after which AWS's SDKs ask again.

An answer is also kept in memory for `GetQueryResults`: up to 256 MiB of them with their requests, or an eighth of the server's memory if that is less, and 10,000 queries, the oldest gone first.

## Who may ask

**Anyone who can reach the server asks as the server.** Clients sign their requests, but only AWS can check a signature, so none is checked. Keep it on a private network.

## What differs from Athena

- `ListQueryExecutions` and `GetQueryRuntimeStatistics` do not know the queries that ran here.
- There is no `.csv.metadata` file beside the answer.
- A sum of two `INTEGER` columns is said to be a `bigint`.
- The streaming API, which the drivers may use on port 444, is not there. The drivers can read from S3 or by `GetQueryResults` instead (`ResultFetcher`).
