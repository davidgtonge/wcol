# A crowd of heavy queries on the server

> **Partial** (a list of the texts that were heavy adopted; a heavy query going first, and a limit on those that wait, rejected)

## Hypothesis

The server plans a query in one of its turns (`--at-once`, 4). One that turns out to be heavy gives its turn back, waits for one of the two heavy turns, and then for a turn again. It holds its plan meanwhile. With many heavy queries at once we expected two things:

- The plans that wait add up, and no memory limit counts them. A plan has 89 bytes for each column of each row group that is read, so 9 MB for 101,000 of them.
- The query that has a heavy turn waits behind all those that have yet to be planned, so the heavy turns stand idle.

## What was tried & results

A harness ran the server in its own process and counted its live memory. The table was 100 files of 10 row groups each, and a heavy query read 101 columns: 101,000 column chunks. Queries had 256 MiB each and waited up to 5 s, as by default. A client that was told 503 asked again after 1 s, as `Retry-After` says. Beside the crowd one client asked a light query every 50 ms. Each run took 20 s, on a busy laptop (load 10 to 42), and the variants ran in turn. Memory is the peak over the server at rest.

- **The variants**, with 60 clients. *First*: the query with a heavy turn goes before all who wait. *Limit*: a heavy query is told 503 at once if four wait for a heavy turn already. *Hint*: the server keeps hashes of the texts that were heavy when they were last planned, and one of those waits for its heavy turn before it is planned.

  | Texts | Variant | Heavy answered, each run | Light answered, each run | Memory, MB |
  |---|---|---|---|---|
  | One for all | main | 6, 4, 4 | 89, 45, 43 | 801 to 866 |
  | | limit | 2, 2, 2 | 5, 6, 8 | 407 to 410 |
  | | first and limit | 6, 6, 14 | 3, 3, 3 | 410 |
  | One for all, later | main | 4, 8, 6 | 99, 104, 143 | 875 to 878 |
  | | hint | 6, 10, 4 | 266, 273, 266 | 847 to 876 |
  | All differ | main | 4, 6, 6, 5, 6, 2 | 48, 129, 112, 137, 65, 31 | 751 to 878 |
  | | hint | 8, 14, 8, 4, 10, 6 | 272, 274, 277, 280, 254, 267 | 787 to 866 |
  | | hint and limit | 10, 8, 6 | 272, 254, 261 | 361 to 375 |
  | None comes twice | main | 6, 2, 4 | 85, 16, 38 | 861 to 878 |
  | | hint | 6, 4, 4 | 100, 18, 59 | 847 to 878 |
  | | hint and limit | 2, 2, 2 | 6, 5, 5 | 410 |

- ***First* alone** ran with clients that ask again at once, for 15 s. With 60 clients heavy answers went from 3, 3 and 2 to 6, 6 and 4, and light ones from 32, 17 and 29 to 2 each time.
- **4 clients** had about 12 heavy answers in 20 s and over 300 light ones, in at most 372 MB. No variant changed that.
- **250 clients** had 4 heavy answers and up to 16 light ones on main, in at most 1.07 GB. The hint changed nothing, as most were never planned within their 5 s.
- **Why light queries starve.** They keep half the turns, but queue for them behind every heavy query that is yet to be planned. Nobody knows that a query is heavy before that, and each that is told 503 comes back and is planned again. *First* and *limit* bring more of them back, sooner.
- **1,010,000 column chunks** are refused even to one client, with status 400: the scan's own records of them need 30 MB, and its part of 256 MiB is 28 MB. That is the query's memory limit at work, and no matter of turns.

## Decision

The hint is in `heavy_texts.rs`. It does what matters most: light queries are answered while a crowd asks again and again. It has no part in what a query may do, only in which turn it waits for first.

It misses two marks. Heavy queries had a median of 8 answers with 60 clients, where 4 clients had 12. And the first wave is planned all at once, so memory peaks as before, at up to 880 MB with 60 clients and 1.07 GB with 250.

**The limit stays out, also beside the hint, though it halves the memory:**

- **Beside Athena it costs money.** A query that finds a crowd here goes to Athena. Today that is after 5 s of waiting for a turn. With the limit, heavy queries would go there at once, and those are the ones that scan most and are paid for by the byte.
- Where no text comes twice it leaves light queries far worse off than before: 5 or 6 answers in 20 s.
