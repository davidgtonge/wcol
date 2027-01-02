# Finding the groups that a LIMIT keeps before reading their names

> **Adopted:** a step finds the ids by the ids alone, and every row of an id that has more than one is kept too · not adopted: giving up where any id has two, one step for each list, finding them where no text is read, where nothing is ordered, or for a LIMIT past 2,000

## Hypothesis

`SELECT c.id, c.name, c.address, SUM(o.spent) AS s ... GROUP BY c.id, c.name, c.address ORDER BY s DESC LIMIT 20` reads, sends, groups and orders every customer's texts to show 20 of them. Where an id has one row, its groups are the id's, so the 20 can be found by the id alone and the texts of 20 customers read. No footer says that an id has one row, so the step has to count, and the answer has to be right for the ids that have more.

## What was tried & results

Instructions and cycles of TPC-H's Q10, and of queries of its shape, against main, on an M-series Mac at scale 2 (300,000 customers) with 4 threads.

**What to do with an id that has two rows.** Its groups may be one for each name, and the step cannot tell which of them come first. The first version then tested no id at all, so a single id repeated in 300,000 made the query 9% slower than before. Now the step counts each id's rows. The query keeps the rows of the first 20 among the ids with one row, and every row of the ids with more:

| Customers | Instructions | Cycles |
| --- | ---: | ---: |
| an id each | -9% | -12% |
| one id twice | -9% | -12% |
| one id in 20 twice | -5% | -10% |
| every id twice, far apart | +12% | +10 to 15% |

The last is the worst case. Such a join is of many rows to many, and the sums it gives count each order twice. Where the ids lie close together, a footer gives it away, as there are more rows than integers between the least id and the greatest, and the step is left out.

**How the two lists are read.** Each can be a subquery that groups for itself, which needs no table written in between. That saved 3 to 6% of Q10's instructions where the one table that both read saves 9%.

**Where it pays:**

| Query | Instructions |
| --- | ---: |
| Q10, its customers' seven columns | -9% |
| ... with 150,000 customers | -8% |
| name and address, of all orders | -11% |
| one short text, the phone | level |
| numbers alone beside the id | +1 to 3% |
| a LIMIT of 6,000, 2% of the ids | -3% |
| a LIMIT of 20,000 | +3% |
| a LIMIT of 60,000 | +14% |
| Q10 with no ORDER BY | -5% |
| name and address of all orders, with no ORDER BY | +5% |

So the step is for a query that reads a text and orders its groups, with a LIMIT and OFFSET of at most 2,000. That is 2% of the 100,000 rows that the named table needs for its join's other side to be grouped first at all.

**Little memory.** The step writes a table, and its graph can need 1 or 2 MiB more than the query. A job whose step was refused ran again with no extra step at all. That left out the groups made before the join too, which need less than the query as written, and a query that ran in 40 MiB was refused. Now it runs again without this one step first.

These are our own runs of queries and data derived from TPC-H, and cannot be compared with published TPC-H results.

## Decision

Adopted on the native host, after `group_first` has made one row of each id on the other side (`sql_parser/top_first.rs`). The answer needs three things. The join is an `INNER` one, so that no group has a NULL id. There is no `HAVING`, which would drop some of the first 20. And the `ORDER BY`, and then the result's columns, which break its ties from left to right, say which of two ids comes first by the id and its aggregates alone.
