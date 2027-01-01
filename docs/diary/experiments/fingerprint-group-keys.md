# Grouping a long text key by its fingerprint

> **Adopted** · [PR #367](https://github.com/davidgtonge/wcol/pull/367)

## Hypothesis

`SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10` (Q33, and Q34 with a constant key) moves 8.5 GB of URL text through the group tables, and their spill, to print ten URLs. On ClickBench's 2 GB machine the two take 73 of WCOL's 302 seconds, about 36 s each, where reading the column alone takes 10 s (Q20). Grouping by a fixed 16-byte stand-in for the text, and reading the text only for the groups printed, should remove most of the gap to the read.

The file gives no shortcut: 217 of its 226 row groups store URL as plain text, having given up their dictionary after about 1 MB, so the file's own dictionary ids cannot stand in for the text.

## What was tried & results

All on full hits, a 6-core Ryzen 5 3600 that other work shares, so the ratios hold better than the seconds.

- **Sizing with a stand-in, before any code.** `GROUP BY URLHash` with `COUNT(*)` and `MIN(WatchID)`, reading the length of URL so that the column is still read: 21.0 s against Q33's 34.2 s at 2 threads in a 2 GiB cgroup, with no spill where Q33 wrote 1.36 GB, and 23.2 s of CPU time against 39.7 s.
- **Two graphs, as a late read's ([PR #367](https://github.com/davidgtonge/wcol/pull/367)).** The scan computes the text's 128-bit xxh3 as two integer columns, hashing each text once. The aggregate groups by those, with the query's counts and the group's least row id, and the root picks `OFFSET + LIMIT + 1` groups. A second graph reads the text back for the winners' row ids, and its root orders those few rows as the one graph would. Against main `c33e36ca`, a scan for each thread:

  | | main | branch |
  |---|---|---|
  | **2 threads, 2 GiB limit** | | |
  | Q33 | 29.8 s | 10.3 s |
  | Q34 | 28.6 s | 10.3 s |
  | Q12 (SearchPhrase) | 3.42 s | 1.75 s |
  | `GROUP BY Title`, top 10 | 13.4 s | 8.7 s |
  | Q36 | 126 ms | 110 ms |
  | Q37 | 72 ms | 72 ms |
  | **12 threads, no limit** | | |
  | Q33 | 5.23 s | 3.15 s |
  | Q34 | 5.73 s | 2.99 s |
  | Q12 | 753 ms | 582 ms |
  | Q37 | 56 ms | 66 ms |

  Q33's CPU time at 2 threads fell from 41.2 to 20.5 s. About two thirds of what is left is the scan: reading, unpacking and hashing the text.
- **Ties at the cut.** The first graph cannot order tied groups by text, as the one graph does. It picks one group past the cut, and where that one ties with the last taken, the query runs as its one graph after all. That spends the first graph for nothing, so the rule keeps to queries whose cut is unlikely to tie:
  - `ORDER BY c LIMIT 10`, ascending, always ties among the groups counted once: left to the one graph.
  - Q38 takes ranks 1001 to 1010 of ten thousand groups, and its cut tied: 60 to 90 ms became 118 ms. So the rule takes at most 100 groups.
- **A key of few values.** `GROUP BY MobilePhoneModel` went from 193 to 338 ms: scans group a small dictionary's rows by its ids, which costs less than their fingerprints. The planner's `few_valued_key` leaves such keys to the one graph (195 against 199 ms with it).
- **Rows a filter drops are not hashed.** The fingerprint kernel hashes only the rows the scan's selection keeps, as Q36 and Q37 keep few of the rows in their row groups.
- **A query that reads few rows.** CI's full-hits run (4 threads, 12 GiB, the fastest of 5) had Q36 and Q37 slower by fingerprint: Q36 87 → 94 ms on x86-64 and 67 → 71 ms on arm64, Q37 47 → 58 ms and 40 → 48 ms. The second graph costs about 5.5 ms on the Ryzen whatever the table's size: 0.3 ms more in the first plan, 1.3 ms to plan the second graph, 2.3 to 2.6 ms to open its scan and 1.1 ms to read ten texts back. The scan reserves 40 to 52 MB for a page that could be as large as its column chunk, and uses about 1 MB. Q36's first graph was 8.7 ms faster than the one graph and Q37's no faster, as they read only the 1.4 million rows of the row groups their filter leaves. So a query runs by fingerprint only if it reads at least 8 million rows, counted over the row groups the footer's bounds leave (`FINGERPRINT_ROWS`); a job's `fingerprintRows` says otherwise, which is how tests on small files reach the path. Q36 and Q37 plan as on main again: on 4 threads, the fastest of 45 runs each took 70.1 ms on main and 72.2 ms here for Q36, and 44.4 and 44.7 ms for Q37. Q12, Q33 and Q34 read all 100 million rows and run as above.
- **Counting those rows walks the table's row groups a second time**, which took Q36's and Q37's plan from 1.8 to 2.9 ms. The walk grouped a table's chunks into a map of a list for each row group. A footer lists its chunks by row group already, so one stable sort does the same, 0.35 ms sooner over full hits' 23,730 chunks, in every query's plan. It leaves these two plans 0.3 to 0.4 ms over main's.
- **A query is turned away by its cheapest test first.** CI's speed gate, set against main's own run, showed each query that takes a few groups by an aggregate costing 0.49 to 0.56 million instructions more on the 500k sample, a fingerprint query or not: 2.3% of Q37. By function under cachegrind, most of it was the table's catalog and statistics, built once to judge the query and once more for its one graph, and the rest the plan and those statistics copied to derive its keys. So what the query says without its table is judged before the table is read (counts alone, no HAVING, one group key that the scan does not compute), and what the statistics say (a text key of many values, the rows read) before the keys are derived. Over main on the sample, on arm64: Q8 from 528 thousand instructions more to 60 thousand fewer, Q13 from 581 thousand more to 6 thousand, Q16 from 510 thousand more to 100 thousand fewer. A query the statistics turn away still builds them twice, as a late read that is not worth reading late does: Q36 and Q37 from 0.57 to 0.46 million more, Q33 from 0.61 to 0.37 million. On full hits neither Q36 nor Q37 moved by more than 0.04% of main's 17.4 and 2.3 billion, before or after, and not in one direction.
- **A table is derived once for the graph that runs next.** A query's one graph is planned over a table its caller derived (`plan_logical_job` takes it), and the job's planner hands the table that judged a query on: to the query's one graph where the rule turns it away or its groups tie at the cut, and to the pick where it does not. Over main on the sample, on arm64, Q36 and Q37 went from 0.46 million instructions more to 25 thousand fewer, and Q33, whose runs differ by 0.1 to 0.2 million, from about 0.4 million more to about 0.3 million fewer. What the rule still costs a query it turns away is its own walk of the row groups to count the rows read, about 30 thousand instructions there, less than the sort above saves every plan. On full hits one derivation is 8.5 to 8.7 million instructions: Q36 went from level with main's 17.36 billion to 9.0 million under, and Q37 from level with main's 2.32 billion to 8.8 million under (0.38%). A late read that is not worth reading late still derives its table twice, as on main: its functions take a table's objects, not the table.

Not built:

- **An exact two-pass count** (count 64-bit hashes, then count the real text for the candidate hashes alone). The stand-in for its first pass alone took 17.0 s against the fingerprint stand-in's 21.0 s for the whole answer, so it would land near 27 to 35 s on the 2 GB machine, little better than today.
- **A dictionary file beside the data**, written once. It is what lets engines that load the data answer in under 2 s, and it is a load step, which WCOL does not have.

## Decision

Adopted, merged on 2026-12-25. The trade that was accepted is exactness: two different texts with one fingerprint would be counted as one group, a chance of about 5 in 10²⁵ among the 18.3 million URLs of hits. `docs/sql.md` states it.
