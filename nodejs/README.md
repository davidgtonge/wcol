# @wcol/node

SQL over Parquet and CSV files on disk, inside Node.js. The [WCOL](https://wcol.dev) engine is
written in Rust and runs on every core of your machine, in the same process as your code. There is
no server and no database file.

```sh
npm install @wcol/node
```

```js
import { query } from '@wcol/node';

const sql = `
  SELECT RegionID, COUNT(*) AS visits, SUM(UserID) AS ids
  FROM hits GROUP BY RegionID ORDER BY visits DESC LIMIT 10`;

for await (const row of query({ hits: 'hits.parquet' }, sql)) {
  console.log(row); // { RegionID: 229, visits: 235008, ids: 598570440268490874131795n }
}
```

The first argument names the tables. Each is one file or a list of files with the same columns:
`{ orders: ['2025.parquet', '2026.parquet'], customers: 'customers.parquet' }`.

Or from the shell, where the answer prints as JSON:

```sh
npx @wcol/node visits.parquet 'SELECT COUNT(*) FROM visits' --table visits
```

This is the `wcol` command that WCOL's releases have, with the same options. Without `--table`, the
table is called `hits`. It can also read several tables and write Parquet files: see
[its options](https://github.com/davidgtonge/wcol/blob/main/docs/command.md). Which SQL runs is in
[the SQL reference](https://github.com/davidgtonge/wcol/blob/main/docs/sql.md).

## Reading an answer

Nothing runs until you read the answer. You can read it once, in one of four ways.

```js
// A row at a time. The query waits for you, so a large answer does not fill memory.
for await (const row of query(tables, sql)) { … }

// Every row at once.
const rows = await query(tables, sql).all();

// Batches of typed arrays: about three times as fast as rows for columns of numbers.
for await (const { rows, columns } of query(tables, sql).columns()) {
  const { name, type, values, valid } = columns[0];
  // valid[i] is 0 where row i is NULL
}

// The bytes of an Arrow stream: see below.
query(tables, sql).arrow();
```

Leave the loop early, with `break` or an error, and the query stops.

Between two batches Node.js has a turn for your timers and requests, whichever way you read. A batch
has up to some 60,000 rows, which may take 50 ms to bring into JavaScript.

### As Arrow

`arrow()` gives the answer as an [Arrow](https://arrow.apache.org) IPC stream, in `Uint8Array`s, a
batch of rows in each. Any Arrow library reads it, and for text it is many times as fast as rows:

```js
import { tableFromIPC } from 'apache-arrow'; // a package of its own, if you want it
const table = await tableFromIPC(query(tables, sql).arrow());

// Or into a file, or an HTTP response.
await pipeline(query(tables, sql).arrow(), createWriteStream('answer.arrows'));
```

- **Types** are those of [this table](https://github.com/davidgtonge/wcol/blob/main/docs/arrow.md#types-of-an-answer).
- **A `SUM` of integers** is a decimal of 128 bits, which `apache-arrow` gives as four integers of 32.
  `CAST(SUM(x) AS DOUBLE)` gives a `number`.
- **Give each column a name of its own** for `apache-arrow`. Where two share one, its `table.schema` says
  that both have the type of the last. `table.getChildAt(0).type` is right.
- **An answer of no rows** still has its schema.

## Parameters

Give the values of a query beside its SQL. Never write into the SQL what came from a user.

```js
const sql = 'SELECT * FROM hits WHERE Title = ? AND CounterID > ? LIMIT 10';
const rows = await query(tables, sql, { params: [title, 60] }).all();
```

A value takes the place of a literal once the SQL has been read, so no text in it is ever SQL. The
same works with `db.query`. You can write parameters in three ways, one for each query:

- `?`, in order, with an array;
- `$1`, `$2` and on, with an array, where one may be used many times;
- `$title`, with an object: `{ params: { title } }`.

| Value | In SQL |
| --- | --- |
| a `number` that is a safe integer, a `bigint` of 64 bits | INTEGER, or BIGINT where it needs to be |
| any other finite `number` | DOUBLE |
| `string` | text |
| `boolean` | BOOLEAN |
| `Date`, of the years 1 to 9999 | TIMESTAMP, in UTC |
| `null` | NULL |

- **Anything else throws** a `TypeError` at once: `undefined`, `NaN`, an array, an object.
- **Every parameter needs a value, and every value a parameter.** Otherwise the query fails with
  `WCOL_BAD_INPUT`.
- **Lists.** Write one parameter for each value: `` `id IN (${ids.map(() => '?')})` ``.
- **Dates.** `DATE ?` is not SQL. Write `CAST(? AS DATE)`, or compare the column with text:
  `EventDate = ?` with `'2013-07-15'`.
- **NULL.** `x = ?` with `null` finds no rows, as `x = NULL` does. `x IS NOT DISTINCT FROM ?` finds
  those where `x` is NULL.
- **A parameter is not a name.** It cannot stand for a table or a column, nor be a whole key of
  `GROUP BY` or `ORDER BY`. If a user picks the column, look it up in a list of your own.

## A connection

`connect` keeps the files open for many queries, which run one at a time unless you ask for more:

```js
import { connect } from '@wcol/node';

const db = connect({ hits: 'hits.parquet' });
const [visits, regions] = await Promise.all([
  db.query('SELECT COUNT(*) AS n FROM hits').all(),
  db.query('SELECT DISTINCT RegionID FROM hits').all(),
]);
await db.close();
```

- **Order.** A query takes its place in the queue when you start to read its answer. The next one
  starts once it has ended, failed or been stopped. A `signal` takes a waiting query out of the
  queue: `db.query(sql, { signal })`.
- **More at once.** With `connect(tables, { concurrency: 4 })`, up to four queries run at the same
  time, on the same open files. See [below](#several-queries-at-once).
- **Do not wait for a query inside a loop over another's rows.** The second waits for the first to
  end, and the first waits for your loop. With a small first answer it works, and once that answer
  grows it hangs. Read the first with `all()`, or use `query()` for one of them. `concurrency: 2`
  leaves room for one such loop, but two of them at once hang again.
- **Files that change.** Each query reads the files as they are when it starts. If one of them is
  written to while a query reads it, that query fails with `WCOL_RETRYABLE`.
- **Closing.** `close()` waits for the answers being read, then closes the files. A query read after
  it fails with `WCOL_CLOSED`. A program can exit without it.

### Several queries at once

`concurrency` is for short queries that wait behind long ones. It is not for more speed: a large
query uses every core by itself, so a queue of those takes about as long as before.

What you give the connection is for all its queries together, and each gets an even part of it, also
while it runs alone:

| Option | For all together | Each, with `concurrency: 4` |
|---|---|---|
| `memory` | What you give. Default: half of what the process may use | A quarter of it |
| `threads`, given | What you give | A quarter of them, and at least one |
| `threads`, not given | The cores, which they share | One for each core |

- **With a small `memory`, a query may be refused** that runs without `concurrency`, as its part is
  too small for it. With less than 1 MiB for each, every query is. With more, it may write to
  temporary files sooner, and take longer.
- **With fewer `threads` than queries at once,** each still has one, so more than you gave run.

`query()` is for one query. Nothing limits how many of them run at once, each with memory of its own.
With one file, a connection saves little: it is for the queue, and for tables of many files, which
it opens only once.

[`examples/server.js`](https://github.com/davidgtonge/wcol/blob/main/nodejs/examples/server.js) puts
a connection behind HTTP, and
[`examples/clickbench.js`](https://github.com/davidgtonge/wcol/blob/main/nodejs/examples/clickbench.js)
sends it the 43 queries of ClickBench all at once. The server has no login: it is for your own
machine.

## Files in S3 and at URLs

A name in S3 or at a URL is refused, unless you pass `remote: true` to `query` or `connect`:

```js
const tables = { hits: 's3://my-bucket/hits.parquet' };
await query(tables, 'SELECT COUNT(*) AS n FROM hits', { remote: true }).all();
```

- **Only for names that your program chooses.** With `remote: true`, whoever chooses a file's name has
  your program send requests: from its network, where it may reach servers that they cannot, and to
  S3 with its credentials. So leave it off where the names of files come from your users.
- **What it reads.** Parquet files, `s3://bucket/path/file.parquet` and `https://host/path/file.parquet`,
  and only the parts of each that a query needs. Name each file, as `*` is not expanded, and copy a
  CSV file to your machine first.
- **Credentials.** They come from where the AWS tools have them: environment variables, the shared
  files, or a container's role. A public bucket needs none. To read from R2 or MinIO, set
  `AWS_ENDPOINT_URL_S3`. The `wcol` command does the same, and its documentation has
  [the whole list](https://github.com/davidgtonge/wcol/blob/main/docs/command.md#files-in-s3-and-at-urls).
- **Requests.** A query makes one for each file, to open it, and more for the columns it reads. A
  connection opens these files again for each query, so that it sees a new version. S3 charges for
  requests, and for bytes that leave its region. A server that says nothing fails the query after a
  minute, and a `signal` ends it sooner.

## Values

What a value is depends on its column's type, never on the value.

| Column | In a row | In `columns()` |
| --- | --- | --- |
| INT8, INT16, INT32 | `number` | `Int32Array` |
| INT64, and `SUM` of any integers | `bigint` | `BigInt64Array` |
| `COUNT` | `number` | `Float64Array` |
| FLOAT, DOUBLE, `AVG` | `number` | `Float64Array` |
| BOOLEAN | `boolean` | `Uint8Array` |
| text, UUID | `string` | `string[]` |
| DECIMAL | `string`, `'12.50'` | `BigInt64Array`, `1250n` with `scale: 2` |
| DATE | `string`, `'2026-12-23'` | `Int32Array` of days since 1970 |
| TIME, TIMESTAMP | `string`, `'2026-12-23 09:30:00'` | `BigInt64Array`, with its `unit` |
| NULL | `null` | `0` in `valid` |

`JSON.stringify` does not take a `bigint`. In SQL, `CAST(x AS DOUBLE)` gives a `number`, which is
exact up to 2^53.

A sum of integers can pass 64 bits. A row then still has all of its digits, and `columns()` refuses
the query, as a typed array cannot hold it.

A column of bytes (BLOB) reads as text, and bytes that are not UTF-8 become `U+FFFD`, the
replacement character. The JSON does the same.

The strings of a row share memory with the rows read around it. If you keep a few rows of a large
answer for a long time, copy their strings.

## Options

```js
query(tables, sql, {
  threads: 4, // default: one for each core
  memory: 512 * 1024 * 1024, // bytes; default: a quarter of what the process may use
  signal: AbortSignal.timeout(5000), // stops the query
});
```

- `memory` is for one query. Five queries at once may use five times as much. A connection's is for
  [all its queries together](#several-queries-at-once), and so are its `threads`.
- The process takes more than `memory`: up to 150 MiB more in our runs on Linux with 4 cores, about 60
  of them for Node.js itself. In a container, leave 256 MiB beside it: 1,280 MiB in all for a `memory`
  of 1 GiB. Rows that you keep come on top.
- What queries have freed goes back to the system a second after the last one ends.
- Past its memory, a query writes to temporary files. If it cannot, it is refused.
- Integer columns that hold dates can be named:
  `{ hits: { files: 'hits.parquet', types: { EventDate: 'DATE', EventTime: 'TIMESTAMP_S' } } }`.
- A table can be one CSV file, whose name ends in `.csv`. Its columns' types come from samples of
  it, and `types: { Code: 'VARCHAR' }` reads a column as text instead. See
  [how CSV is read](https://github.com/davidgtonge/wcol/blob/main/docs/csv.md).
- For TypeScript, `query<{ RegionID: number; visits: number }>(…)` types the rows.

## Errors

A query that fails throws a `WcolError` with a `code`:

- `WCOL_REFUSED`: WCOL does not support this SQL, or cannot run it in this much memory.
- `WCOL_BAD_INPUT`: a file or column that is not there, a file in S3 that you may not read, a file that is not valid Parquet or CSV, or text that is not SQL, such as a string that never ends.
- `WCOL_RETRYABLE`: the machine failed, such as a full disk, a server did not answer, or a file was written to meanwhile.
- `WCOL_CLOSED`: the connection was closed before the query was read.
- `WCOL_BUG`: a fault in WCOL. Please [report it](https://github.com/davidgtonge/wcol/issues).

## Where it runs

Node.js 22.12 or later, on:

- Linux x64 and arm64, with glibc 2.28 or later. Alpine does not have glibc: use an image such as
  `node:24-slim`.
- macOS on Apple silicon.
- Windows x64.

On x64 the CPU needs AVX2: Intel since 2013, AMD since 2015. Electron does not work, as it does not
let an add-on share its memory.

WCOL does not read from a `Buffer`.

## Licence

MIT. The native packages include the licences of the libraries inside them.
