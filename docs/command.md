# The command

```sh
wcol hits_subset_500k.parquet \
  "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 3"
```

```json
{"columns":["RegionID","n"],"rows":[[229,235008],[2,89540],[1,21015]]}
```

`wcol` reads Parquet and [CSV](#csv-files) files, answers one query, and stops. The files are on your machine, or [in S3 or at a URL](#files-in-s3-and-at-urls). It never changes a file. If a file changes while a query reads it, the query fails, so an answer never mixes two versions of a file. WCOL prints the answer, or [writes it to Parquet files](transform.md#on-your-machine). These examples use the sample file from the [install](install.md) page.

In the query, the file is a table called `hits`. Use `--table` to give it a better name:

```sh
wcol hits_subset_500k.parquet "SELECT COUNT(*) AS views FROM visits" --table visits
```

```json
{"columns":["views"],"rows":[[500000]]}
```

## Several files

`--source` names a table and its files, in place of the one file before the query. Give it once for each table:

```sh
wcol --source orders=o1.parquet,o2.parquet --source customer=customer.parquet \
  "SELECT c.name, COUNT(*) AS orders FROM orders AS o
   JOIN customer AS c ON o.custkey = c.custkey GROUP BY c.name"
```

Here `orders` is the rows of both its files. The files of a table need the same columns. A table of CSV has one file.

## Files in S3 and at URLs

A Parquet file can be somewhere else:

```sh
wcol https://datasets.clickhouse.com/hits_compatible/hits.parquet "SELECT COUNT(*) FROM hits"
```

That file has 14.8 GB, and WCOL counts its 99,997,497 rows by reading 2.4 MB of it. It asks for the end of the file, which says where everything is, and then only for the parts that the query needs. Of a file of up to 64 KB, that first request brings all, so WCOL makes no other. A query of more than 64 files makes them. When the query is done, the requests and bytes go to standard error with the time.

These names work wherever a file's name does, so `--source` can take several, and join them with files on your machine:

| Name | File |
|---|---|
| `s3://bucket/path/file.parquet` | An object in S3, or in storage that speaks its protocol, such as R2 or MinIO |
| `https://host/path/file.parquet` | A file on any web server that answers range requests. `http://` works too. In `--source`, write a comma in a URL as `%2C`, and give files on your machine before a URL with a `?` |

For S3, WCOL finds its settings where the AWS tools do. Environment variables come first:

| Setting | Variables | In the shared files |
|---|---|---|
| Credentials | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` if they are temporary | `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token` |
| Region, if not `us-east-1` | `AWS_REGION`, `AWS_DEFAULT_REGION` | `region` |
| Endpoint, if not AWS | `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` | `endpoint_url` |

- **Shared files.** They are `~/.aws/credentials` and `~/.aws/config`, or those that `AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE` name. `AWS_PROFILE` picks the profile. WCOL opens them only for a query that names a file in S3.
- **Public buckets.** Without credentials, WCOL sends requests that are not signed, which is enough for a public bucket.
- **AWS Lambda.** It sets the variables itself, so there is nothing to do.
- **Roles.** Without an access key in the variables, WCOL uses the role that EKS gives a service account (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`). Without one in the shared files either, it uses a container's role on ECS or EKS (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or `AWS_CONTAINER_CREDENTIALS_FULL_URI`).
- **Not used.** WCOL does not get credentials from SSO, an EC2 machine's role, or a profile that assumes a role or runs a program. To use one of those, run `aws configure export-credentials --format env` and set the variables that it prints.

These are refused, each with a message:

- a CSV file, a pattern such as `*.parquet`, and a bucket or a folder in place of a file
- `--output` to S3 or a URL
- a server that sends the whole file when asked for a part of it, or that gives a file neither a strong `ETag` nor a `Last-Modified` time
- a URL with a user name or a password in it

WCOL does not use the proxy that `HTTPS_PROXY` names. It trusts the certificates that Mozilla does, and no others.

## CSV files

A file whose name ends in `.csv` or `.tsv` is read as CSV:

```sh
printf 'name,city,joined\nAda,London,2024-03-01\nLin,Taipei,2025-07-19\n' > people.csv
wcol people.csv "SELECT city, joined FROM people WHERE name = 'Lin'" --table people
```

```json
{"columns":["city","joined"],"rows":[["Taipei","2025-07-19"]]}
```

WCOL finds the delimiter, the names and the types from samples of the file. If a later value does not fit its column's type, the query fails and names the value and the column. To read that column as text, add `--types COLUMN=VARCHAR`.

[CSV files](csv.md) says what is read and what is refused, and how to [turn a CSV file into Parquet](transform.md#from-csv).

A command built with the feature `vortex` reads [Vortex files](vortex.md) too. The released one does not have it.

## Options

Options come before or after the file and the query, which are always in that order. Put a space between an option and its value, not `=`. `wcol --help` lists them, and `wcol --version` names the release.

| Option | Without it | Meaning |
|---|---|---|
| `--table NAME` | `hits` | What the query calls the file |
| `--source NAME=FILE,…` | the file before the query | A table's name and [its files](#several-files), once for each table |
| `--types COLUMN=TYPE,…` | the file's own types | Reads whole numbers [as dates or times](#dates-kept-as-numbers), or a [CSV](#csv-files) column as text. With `--source`, these are columns of the table that `--table` names |
| `--row-cap N` | 100,000 | The most rows to print. `0` prints them all |
| `--timeout SECONDS` | no limit | How long the command may run, in whole seconds. Past that it stops [with an error](#errors) |
| `--memory BYTES` | most of the machine's memory | [The memory budget](#memory-and-threads), in bytes |
| `--output FILE` or `FOLDER/` | the answer is printed | [Writes the answer](transform.md#on-your-machine) as a Parquet file, or a folder of them. It replaces nothing |
| `--partition-by COLUMN,…` | all rows together | With `--output`, [a folder for each value](transform.md#a-folder-for-each-value) |
| `--target-file-bytes N` | a file for each task that writes | With `--output FOLDER/`, the size of file to aim for |
| `--target-row-group-rows N` | 122,880 | With `--output`, the most rows of a [row group](transform.md#what-is-in-a-file) |
| `--threads N` | one a core | How many threads work on the query. `0` works on it on the command's own thread alone |
| `--share N` | 1 | How many copies of `wcol` run at once. Each then takes its share of the memory and threads |
| `--nodes N` | one a thread, up to 128 | The most scans to split the file between. For files [in S3 or at URLs](#files-in-s3-and-at-urls) the default is up to four a thread, as they mostly wait, and a server far away can be worth more. There is rarely a reason to set it, but `--nodes 1` reads a [CSV file with long quoted text](csv.md#how-it-is-read) that is refused without it |

## What it prints

The answer goes to standard output, as one line of JSON:

- `columns` holds the names of the columns.
- `rows` holds the rows, each a list of values in the same order.
- `truncated` is there, and `true`, only if `--row-cap` cut the answer short.

When the query is done, the time and the number of tasks go to standard error, as in `4.9 ms, 6 tasks on 10 workers`. If the memory had no room for as many tasks as usual, it says how few there were, as in `at most 2 at a stage to fit the memory`: more memory may make such a query faster. So do the requests and bytes that files in S3 or at URLs took, and how many of the requests were for the rest of an answer that came far slower than the others. Add `2>/dev/null` to hide them.

Most values look as you would expect. A few need care:

- A whole number past 2⁵³ is text, because many JSON readers would round it. IDs are often this large.
- Dates and times are text, as in `"2013-07-15"`.
- `NULL` is `null`. The floats that JSON has no number for are text, such as `"Infinity"`.

[Column types](sql.md#column-types) has the full list.

JSON is easy to turn into something else. With [jq](https://jqlang.org), this prints CSV:

```sh
wcol hits_subset_500k.parquet \
  "SELECT UserID, COUNT(*) AS views FROM hits GROUP BY UserID ORDER BY views DESC LIMIT 3" |
  jq -r '.columns, .rows[] | @csv'
```

```text
"UserID","views"
"5705194083846317709",532
"1257144732630861346",524
"4885305169967046117",516
```

## Dates kept as numbers

Some files keep dates as plain whole numbers. The sample is one: `EventDate` counts days, and `EventTime` counts seconds, both since 1970. `--types` tells WCOL what they are:

```sh
wcol hits_subset_500k.parquet \
  "SELECT MIN(EventTime) AS first, MAX(EventTime) AS last FROM hits" \
  --types EventDate=DATE,EventTime=TIMESTAMP_S
```

```json
{"columns":["first","last"],"rows":[["2013-07-14 20:00:00","2013-07-15 19:59:59"]]}
```

`DATE` is for days and `TIMESTAMP_S` is for seconds. The only other type is `VARCHAR`, for [CSV](#csv-files). A column that the file already calls a date or a time needs nothing.

## Memory and threads

A query keeps to a memory budget. It is three quarters of the machine's memory, or all but 1 GiB of it on a machine with more than 4 GiB. In a container, the container's limit counts as the machine's memory. What does not fit in the budget goes to temporary files, which only your user can open and which are gone when the command ends.

To leave more for other programs, set a smaller budget. This is 256 MiB, on two threads:

```sh
wcol hits_subset_500k.parquet \
  "SELECT COUNT(DISTINCT UserID) AS users FROM hits" --memory 268435456 --threads 2
```

```json
{"columns":["users"],"rows":[[34565]]}
```

The budget covers the query's own data. The program needs up to about 125 MiB on top of it, so set `--memory` lower than the limit you want to stay under.

A query that cannot run in its budget is refused before it starts, with a message that says how much it needs. Fewer threads need less.

Temporary files go to the folder that `TMPDIR` names, or `/tmp`. Some Linux systems keep `/tmp` in memory, and there the files count towards the machine's or the container's memory. `df -h /tmp` shows `tmpfs` on such a system. Set `TMPDIR` to a folder on a disk there.

## Files you do not trust

A file of a few hundred bytes can claim billions of rows, which take minutes to add up. Set `--timeout` when a file or a query comes from someone else, so that it cannot run for ever. The time counts from when the command starts until the answer is printed or the export has its name. An answer that is still printing when it runs out is cut short, so check that the command exited with 0. An export that runs out of time leaves no file.

## Errors

`wcol` exits with 0 when it has printed or written the answer. For any problem it prints nothing to standard output, says what is wrong on standard error, and exits with a code that says whose problem it is:

| Exit code | What went wrong | Try again? |
|---|---|---|
| 1 | The command, the query or a file is wrong: an option is misspelled, a column is unknown, a string in the query never ends, a file is not Parquet, or is a folder, or one you may not read, `--output` names something that is there or a folder you may not write in | Not until you have fixed it |
| 2 | WCOL does not do this: SQL it does not run, a query that needs more than `--memory` or `--timeout` allow | Not as it is. Change the query or the limits |
| 3 | Something outside WCOL failed: a server is away, the disk is full, a file changed while the query read it, the system has no thread or open file left to give, the answer could not be printed. If that is because nothing reads the pipe it goes to any more, as in `wcol ... \| head -0`, it says nothing | Yes, later |
| 4 | WCOL is at fault. That includes a panic in a task or a read on the query's worker threads, which is caught and reported as `panicked: ...`. Please [report it](https://github.com/davidgtonge/wcol/issues) | No |
| 101 | WCOL panicked where no worker thread catches it: outside the query's tasks, or in a task under `--threads 0`, which runs them on the command's own thread. Also its fault: standard error has the panic's message. Please report it | No |

A command that a signal stops, as Ctrl-C does, ends as the signal ends it.

```sh
wcol hits_subset_500k.parquet "SELECT Region FROM hits"
```

```text
unknown column "Region"
```

| Message | What to do |
|---|---|
| `usage: wcol <file.parquet \| file.csv> …` | The file or the query is missing, or there is an argument too many |
| `unknown option …` | Check its spelling against [the options](#options). A file whose name starts with `-` is given as `./-…` |
| `…=…: an option's value comes after a space, not =` | Write `--threads 4`, not `--threads=4` |
| `…: it changed while a query read it` | Run the query again once nothing writes to the file |
| `…: exists, and an export replaces nothing` | Give `--output` another name, or delete what is there |
| `…: there is no such file (404 …)` | Check the bucket and the key, or the URL |
| `…: access is denied (403 …)` | Check [the credentials](#files-in-s3-and-at-urls) and what they may read. If the request was not signed, the message says so |
| `…: its bucket is in …, not …` | Set `AWS_REGION` to what the message says |
| `…: its server …`, `…: no connection to its server …` | The server is slow, busy or away. WCOL has already asked four times, so try later |
| `not a Parquet file` | Check the path. WCOL reads Parquet, and CSV if the name ends in `.csv` or `.tsv` |
| `…: task 3: the scan task failed: column 'URL' in row group 2, page at byte … of the file: …` | That file is damaged, or its statistics are wrong. Write it again from its source |
| `… which WCOL does not read …` | The file is valid, but stored in a way WCOL cannot decode. Write it with another encoding or codec, such as ZSTD |
| `unknown column "…"` | Check the name. Case does not matter |
| `FROM … is not a table in sources` | Call the table `hits`, or name it with `--table` or `--source` |
| `sql is not supported by the planner: …` | WCOL [does not run this SQL](queries.md#write-this-instead). The rest of the message says which part |
| `invalid sql: … at 29` | The query is not SQL: a quote or a `/*` comment that never ends, for example. The number is the byte of the query where it goes wrong, counted from 0 |
| `the query took longer than --timeout …` | Raise `--timeout`, or ask for less |
| `… over the host's budget of …` | Raise `--memory`, or lower `--threads` |
