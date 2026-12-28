# What the server fetches ahead of its scans

> **Rejected** (more requests at once, smaller requests, the order before #777)

## Hypothesis

The server fetches what a query's scans will read before they ask, up to a byte budget: requests of up to 8 blocks (2 MiB), 32 at once beside the scans' own. Since #777 they follow the scans' queues, where before they followed the scans' lists of row groups. That made ClickBench's Q24 over one file, with a cold cache, 9 to 15% slower. Its scans opened half as many requests of their own (18 to 9) and waited about twice as long in all for a block that was being fetched (729 to 1,369 ms over 4 threads, on Neoverse-N2). We expected one of these to win it back:

- **More requests at once**, 64 for 32: the scans' own used to come on top of the 32, and now wait among them.
- **Smaller requests**, so that a scan waits less for the one that has its block.
- **The order before #777.**

## What was tried & results

One build of `wcol-server` with a setting ran against itself without it, taking turns, 25 rounds in one CI job. The table was 3 million rows of hits, as one file and as 30, and the queries Q12, Q23, Q24 and Q33 on 4 threads, each with a cold cache. **The store was simulated:** a local HTTP server that answers 30 ms late, at 100 MB/s a connection. Nothing here was measured on S3. Changes are of the median time.

- **64 at once, one query at a time.** Four machines: Neoverse-V3 twice, Xeon 6975P-C, Xeon Platinum 8573C. It fetches the same bytes in no more requests.

  | Query, files | No limit on the line | 600 MB/s over all connections |
  |---|---|---|
  | Q24, one | −20, −19, −6, −2% | −3, −3, 0, +2% |
  | Q24, 30 | −16, −16, −8, −3% | +5, +5, +5, +5% |
  | Q23, one | −8, −8, −2, +2% | +1, +1, +2, +5% |
  | Q23, 30 | −14, −15, −4, 0% | 0, 0, +2, +4% |
  | Q33, one | 0, 0, +1, +1% | +8, +9, +3, +1% |
  | Q33, 30 | 0, 0, +1, +2% | +9, +10, +7, +4% |

- **64 at once, eight queries at a time**, each over its own copy of the file, until the last ended. With no limit on the line it was level, from −1 to +3%: the 256 requests that all queries share (`STORE_REQUESTS`) bind either way. At 600 MB/s it took 0 to 6% longer.
- **Memory of 64 at once.** A request holds its bytes until its blocks are written, and no limit counts them: up to 128 MiB a query, for 64 MiB. The server's peak rose by about 120 to 130 MiB with four queries at once, and by 170 to 330 MiB with eight.
- **A cache smaller than the query reads** saw no change from 64 at once: its budget gives fewer than 32 requests.
- **Smaller requests** (Neoverse-N2, Xeon 6975P-C). With 4 blocks each, Q23 with the default cache took 3 to 8% longer, and all cells together 0.3 and 0.9%, for 1.26 times the requests. With only the first row group of each scan in requests of 2 blocks or of 1, all together took 3% and 5 to 7% longer, for 1.5 and 1.8 times the requests.
- **The order before #777**, on top of #778 (Neoverse-V3, Xeon Platinum 8573C). With the small caches Q24 took 4 to 16% less and Q23 6 to 12% more. With the default one Q24 over one file took 3 to 4% less, and over 30 files 1 to 3% more.
- **Q33 over 30 files is no matter of reading.** #778 made it 3% slower on the two Xeons with the default cache, and 6 to 8% with a small one. Before and after it made 57 requests for 90 MB with the default cache. With 64 at once its threads spent no longer on reading than before #778 (1,010 ms over 4 threads for 1,064, on the 8573C), and it was still 5% slower. The cause is not known.

## Decision

All stays as it was: 32 requests at once, of up to 8 blocks, in the order of the queues. 64 wins on a wide line and loses on a full one, and the server does not know which it has. A rule that watches the line would be one more mechanism, for a gain that is only measured on a simulated store.

A run against S3 itself, from the machines that such a server has, could change this.
