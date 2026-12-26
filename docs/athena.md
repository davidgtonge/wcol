# In front of Athena

`wcol-server` can stand in front of Amazon Athena. It answers Athena's own API, so a client needs only another address. It runs the queries it can on its own machine, and Athena runs the rest.

**It has never run in a real AWS account.** It has run beside stand-ins for Athena, Glue, S3 and a role's keys. Its signatures for Athena and Glue match those of the `aws` command.

## Starting it

```sh
AWS_REGION=eu-west-1 wcol-server --athena sales --listen 0.0.0.0:8080
```

It answers for the Iceberg tables of one database of the Glue catalog, here `sales`. There is no list of tables to give. The first query of a table goes to Athena while the server reads where the table is, and later ones run here. After an hour in which no query names a table, it is forgotten.

At the start the server asks Glue for the database, so a wrong role, region or name shows at once. The region is `us-east-1` if nothing says another.

### In a container

Build the image from the root of the repository. It is not published anywhere yet:

```sh
docker build -f rust/wcol-server/Dockerfile -t wcol-server rust
```

It needs one setting, the database:

```sh
docker run -p 8080:8080 -e AWS_REGION=eu-west-1 -e WCOL_ATHENA=sales wcol-server
```

An image built on an ARM machine runs on ARM only (Graviton), and one built on x86-64 on that. On x86-64 it needs a processor of 2013 or later.

Every flag but `--table` can be set in the environment, by its name in capitals after `WCOL_`:

| Setting | If not given | |
|---|---|---|
| `WCOL_ATHENA` | | The database |
| `WCOL_AT_ONCE` | 4 | Queries that run at once, which share the memory equally |
| `WCOL_THREADS` | the container's cores | Each query's threads |
| `WCOL_MEMORY` | most of the container's limit | Bytes for all queries that run at once |
| `WCOL_CACHE` | 1 GiB | Bytes of disk for blocks of the tables' files. More saves reads from S3 |
| `WCOL_TIME_LIMIT` | 30 | Seconds a query may run here before it goes to Athena |
| `WCOL_ROW_CAP` | 100,000 | The most rows of an answer given here |
| `WCOL_HEAVY` | 128 MiB | Bytes a query scans to be a heavy one, of which half as many run at once |

On ECS and Kubernetes:

- **Its role**: the task role on ECS, or the service account's on EKS.
- **Disk**: the cache and what queries spill are under `/tmp`. If the container's own disk is read-only, mount a volume there. Do not mount memory, as it would count towards the limit. The cache is empty after a restart.
- **Health**: `GET /health` on port 8080 is `ok` once queries are answered. ECS and Kubernetes ignore the image's own health check, so give it to the load balancer or the pod's probes. For a check that is a command, there is `/usr/local/bin/wcol-server --health`.
- **No shell**: the image has none, nor a package manager. `kubectl debug` can bring one beside it.
- **User**: it runs as user 10001, needs no privileges, and takes a read-only disk.
- **Copies**: run one. Only the copy that ran a query knows it, so a client whose next request reached another would be told there is no such query.
- **Restarts**: it stops at once when told to. The queries running then are lost, and so are answers not yet fetched.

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

A query goes to Athena if WCOL refuses it or fails, if it is the first of its table, if no turn is free, or if it takes longer than its time limit. So does one:

- of another database or catalog, or with no database
- that names a table of another database, or a `WITH` query as it names one of its tables with the database
- of a table that is not Iceberg, or that Lake Formation governs, since its rules may hide rows or columns
- with `ExecutionParameters`
- whose answer has more rows than `--row-cap`, or over 64 MiB
- with a `SUM` of integers past 64 bits, which fails in Athena, or a column of a type that is not given here, such as `UUID`
- whose workgroup is disabled, has its answers encrypted by the client (`CSE_KMS`), or has no place for them

The server prints the reason for each.

A table may be named alone, with its database, or with its catalog too: `orders`, `"sales"."orders"` and `"AwsDataCatalog"."sales"."orders"` are the same, in any case.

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
