# TPC-H beside DataFusion: decimals and joins

> **Rejected** (taking decimals or joins in the accelerator, until WCOL's engine is faster at them)

## Hypothesis

[The accelerator](../../datafusion.md) leaves all 22 queries of TPC-H to DataFusion: 18 for a join, and Q1, Q6, Q15 and Q20 for decimals. We expected it to make them faster if it took them.

## What was tried & results

WCOL ran the queries itself, beside DataFusion 56, over TPC-H at scale 1 as DuckDB writes it. All of it is from one machine, a Ryzen 5 3600 with other work on it, so small differences mean nothing. Each engine had 4 threads, planning is counted, and the runs took turns. WCOL ran as a library in a bench program, not as its command. DataFusion's figure is the better of its two, with filters pushed down and without.

### Decimals

Medians of 5 rounds, in milliseconds, with CPU time in brackets. The queries of `lineitem` alone, and the grouping by itself of those that join:

| | DataFusion | WCOL |
| --- | ---: | ---: |
| Q1 | 107 (376) | 131 (517) |
| Q6 | 33 (113) | 30 (121) |
| The grouping of Q15 | 32 (112) | 36 (139) |
| The grouping of Q20 | 64 (237) | 124 (351) |
| `SUM` of a decimal, of the whole table | 6.7 (22) | 3.9 (14) |
| `COUNT(*)` by the two keys of Q1 | 27 (98) | 36 (140) |

The last has no decimal in it. Q1 loses much of its time to grouping by two short texts of few values.

What an accelerator that takes decimals would have to make the same:

| | DataFusion | WCOL |
| --- | --- | --- |
| A column | `DECIMAL` of up to 38 digits, or 76 | up to 18 digits, in INT32 or INT64 |
| `+`, `-`, `*` of a row | 128 bits, or 256 | 64 bits: past them the query fails as it runs |
| `SUM` of a `DECIMAL(15, 2)` | `DECIMAL(25, 2)` | `DECIMAL(38, 2)` |
| `SUM` of Q1's products | `DECIMAL(38, 4)` and `(38, 6)` | the same |
| `AVG` of a `DECIMAL(15, 2)` | `DECIMAL(19, 6)`, cut and not rounded: 25.522005 | a double: 25.522005853 |

The values of TPC-H fit in 64 bits, but their declared types do not say so: those of Q1's products have up to 38 digits.

### Joins

The 22 queries whole, medians of 5 runs in milliseconds. WCOL's graphs ran within half of the machine's memory, 31 GiB. WCOL refuses none, and all its answers are DataFusion's, in the same order.

| Query | DataFusion | WCOL | | Query | DataFusion | WCOL |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| Q1 | 92 | 134 | | Q12 | 38 | 130 |
| Q2 | 25 | 168 | | Q13 | 72 | 207 |
| Q3 | 56 | 181 | | Q14 | 49 | 67 |
| Q4 | 34 | 157 | | Q15 | 69 | 45 |
| Q5 | 75 | 459 | | Q16 | 22 | 69 |
| Q6 | 30 | 27 | | Q17 | 71 | 330 |
| Q7 | 107 | 1246 | | Q18 | 155 | 1053 |
| Q8 | 68 | 391 | | Q19 | 68 | 94 |
| Q9 | 119 | 1936 | | Q20 | 52 | 131 |
| Q10 | 89 | 196 | | Q21 | 153 | 1154 |
| Q11 | 19 | 68 | | Q22 | 27 | 68 |

By geometric mean WCOL takes 3.4 times as long. It wins Q6 and Q15, and none of the 18 that are left for a join.

The times are of 2026-12-28. Since then WCOL's joins changed much: see [the hash join](../decisions/hash-join.md). They say nothing of today's.

## Decision

The accelerator takes neither. Decimals would win Q6 alone, by 3 ms, for an estimated 200 lines. Joins would make every query slower that they let in. Faster grouping by a few short texts, or faster joins, in WCOL's engine would be the reason to measure this again.
