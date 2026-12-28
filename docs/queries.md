# Queries

WCOL speaks DuckDB's SQL, and gives the answers that DuckDB gives. It does not run all of it. What it cannot run, it refuses with a message that says why. Text that is not SQL, such as a string that never ends, it calls invalid, as DuckDB does.

This page is a tour of what runs, with an example of each kind. Each one runs on the sample file from the [install](install.md) page:

```sh
wcol hits_subset_500k.parquet "SELECT COUNT(*) AS views FROM hits"
```

```json
{"columns":["views"],"rows":[[500000]]}
```

The sample holds 500,000 page views of a website, all from 15 July 2013. A row is one view. It says who came (`UserID`), from where (`RegionID`), to which page (`URL`) and when (`EventTime`), and has some 100 more columns. In the examples, a table under a query is its answer.

[SQL in full](sql.md) has every rule. [What is supported](https://wcol.dev/docs/#features) shows what runs on your machine, in the browser and on Cloudflare.

## Filter, group and sort

```sql
SELECT RegionID, COUNT(*) AS views, COUNT(DISTINCT UserID) AS users
FROM hits
WHERE IsRefresh = 0
GROUP BY RegionID
HAVING COUNT(*) > 5000
ORDER BY views DESC
LIMIT 5
```

| RegionID | views | users |
| ---: | ---: | ---: |
| 229 | 120200 | 13529 |
| 2 | 45858 | 5574 |
| 1 | 10775 | 1055 |
| 208 | 9000 | 1375 |
| 7 | 5110 | 531 |

The aggregates are `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(DISTINCT x)`, and `APPROX_COUNT_DISTINCT`, which is faster and not exact.

## Text

`LIKE`, `ILIKE` and regular expressions search in text. `REGEXP_REPLACE` can pull a part out of it, such as the site in a link:

```sql
SELECT REGEXP_REPLACE(Referer, '^https?://([^/]+)/.*$', '\1') AS site,
  COUNT(*) AS views, ROUND(AVG(LENGTH(Referer)), 1) AS length
FROM hits
WHERE Referer LIKE '%://%/%'
GROUP BY site
ORDER BY views DESC
LIMIT 3
```

| site | views | length |
| --- | ---: | ---: |
| tambov.irr.ru | 303742 | 75.2 |
| go.mail | 45728 | 99 |
| tambov.irr.ua | 28971 | 68 |

## Dates and times

A date in quotes compares with a date column. `EXTRACT` takes a part of a date or time, and `DATE_TRUNC` rounds it down. The sample keeps its times as plain numbers, so the command has to [say that they are times](command.md#dates-kept-as-numbers):

```sh
wcol hits_subset_500k.parquet --types EventTime=TIMESTAMP_S "
  SELECT DATE_TRUNC('hour', EventTime) AS hour, COUNT(*) AS views
  FROM hits
  WHERE EventTime >= '2013-07-15 12:00:00'
  GROUP BY hour
  ORDER BY hour
  LIMIT 3"
```

```json
{"columns":["hour","views"],"rows":[["2013-07-15 12:00:00",19665],["2013-07-15 13:00:00",19062],["2013-07-15 14:00:00",18332]]}
```

## Values that depend on a condition

`CASE WHEN` picks a value for each row. Inside an aggregate, it counts only some of the rows:

```sql
SELECT CASE WHEN ResolutionWidth < 1024 THEN 'small'
    WHEN ResolutionWidth < 1600 THEN 'medium' ELSE 'large' END AS screen,
  COUNT(*) AS views,
  COUNT(CASE WHEN IsRefresh = 1 THEN 1 END) AS refreshes
FROM hits
GROUP BY screen
ORDER BY views DESC
```

| screen | views | refreshes |
| --- | ---: | ---: |
| large | 338347 | 165364 |
| medium | 140153 | 68526 |
| small | 21500 | 10275 |

## Queries inside queries

`WITH` gives a query a name, to read it like a table:

```sql
WITH visitors AS (
  SELECT UserID, COUNT(*) AS views FROM hits GROUP BY UserID
)
SELECT COUNT(*) AS users, MAX(views) AS most, ROUND(AVG(views), 1) AS average
FROM visitors
```

| users | most | average |
| ---: | ---: | ---: |
| 34565 | 532 | 14.5 |

A query can also be a value, or a list to look in:

```sql
SELECT RegionID, COUNT(*) AS views
FROM hits
WHERE UserID IN (SELECT UserID FROM hits WHERE MobilePhoneModel = 'iPad')
  AND ResolutionWidth > (SELECT AVG(ResolutionWidth) FROM hits)
GROUP BY RegionID
ORDER BY views DESC
LIMIT 3
```

| RegionID | views |
| ---: | ---: |
| 2 | 124 |
| 229 | 103 |
| 208 | 98 |

## Window functions

A window function looks at other rows of the answer. This one numbers each region's search phrases, the most common first. The query around it keeps the first two:

```sql
SELECT RegionID, place, SearchPhrase, searches
FROM (
  SELECT RegionID, SearchPhrase, COUNT(*) AS searches,
    ROW_NUMBER() OVER (PARTITION BY RegionID
      ORDER BY COUNT(*) DESC, SearchPhrase) AS place
  FROM hits
  WHERE SearchPhrase <> ''
  GROUP BY RegionID, SearchPhrase
) AS ranked
WHERE place <= 2 AND RegionID IN (2, 229)
ORDER BY RegionID, place
```

| RegionID | place | SearchPhrase | searches |
| ---: | ---: | --- | ---: |
| 2 | 1 | ведомосковский | 1520 |
| 2 | 2 | ведомосквы вы из | 1028 |
| 229 | 1 | ведомосквы вместу | 2711 |
| 229 | 2 | ведомосквиталия страции | 961 |

`QUALIFY` keeps rows by a window function without the query around it. `RANK`, `LAG`, `LEAD`, running totals and moving averages work too.

## Several queries in one answer

`UNION ALL` puts one answer under another. `UNION`, `INTERSECT` and `EXCEPT` compare them.

```sql
SELECT 'searches' AS kind, COUNT(*) AS views FROM hits WHERE SearchPhrase <> ''
UNION ALL
SELECT 'adverts', COUNT(*) FROM hits WHERE AdvEngineID <> 0
ORDER BY views DESC
```

| kind | views |
| --- | ---: |
| searches | 63537 |
| adverts | 13701 |

## Joins

A query can join several tables, each of one or more files: name them in [the command](command.md#several-files) or in [the job](job-api.md#request). In the browser there is one file, which can be joined with itself. This joins two queries of one file, to compare all views with those from tablets:

```sql
SELECT everyone.RegionID, everyone.views, tablets.views AS tablet_views
FROM (SELECT RegionID, COUNT(*) AS views FROM hits
      GROUP BY RegionID) AS everyone
JOIN (SELECT RegionID, COUNT(*) AS views FROM hits
      WHERE MobilePhoneModel = 'iPad' GROUP BY RegionID) AS tablets
  ON everyone.RegionID = tablets.RegionID
ORDER BY everyone.views DESC
LIMIT 3
```

| RegionID | views | tablet_views |
| ---: | ---: | ---: |
| 229 | 235008 | 5326 |
| 2 | 89540 | 2102 |
| 1 | 21015 | 228 |

[The rules for joins](sql.md#from-and-joins) say what a join may be.

## Write this instead

WCOL refuses the SQL on the left. The SQL on the right gives the same answer.

| Refused | Runs |
|---|---|
| `COUNT(*) FROM hits WHERE RegionID = '229'` | `COUNT(*) FROM hits WHERE RegionID = 229` |
| `COUNT(DISTINCT (OS, UserAgent)) FROM hits` | `COUNT(*) FROM (SELECT DISTINCT OS, UserAgent FROM hits) AS pairs` |
| `MEDIAN(Age), STDDEV(Age) FROM hits` | `MEDIAN(Age), (SELECT STDDEV(Age) FROM hits) FROM hits` |

Some things have no other way to write them yet: `STRING_AGG`, `PIVOT` and recursive queries.

## Differences from DuckDB

In eight places the answer is not DuckDB's:

- A number with a point, such as `0.35`, is a float, unless it is next to a `DECIMAL` or compared with whole numbers. DuckDB always makes it an exact decimal. So `x * 0.35 = 1.05` is false for `x = 3`, where DuckDB finds it true. Compare with a range instead. For the same reason WCOL refuses `ROUND(x * 0.35)`, and runs `ROUND(CAST(x AS DOUBLE) * 0.35)`. A `DECIMAL` column does compare and compute exactly.
- Next to such a number, as in `UserID + 0.5`, `COALESCE(UserID, 0.5)` or `GREATEST(UserID, 0.5)`, a whole number past 2⁵³ loses its last digits. DuckDB keeps them.
- A number with an exponent is a `DOUBLE`, and a whole number is compared with it as it is. DuckDB rounds the whole number to a `DOUBLE` first, so past 2⁵³ its neighbours match too: `UserID = 9007199254740992e0` also finds 9007199254740993.
- A whole number or a `DECIMAL` `% 0` is `NULL`. DuckDB stops the query with an error.
- The `SUM` of a `DECIMAL` next to a number with more digits after its point keeps them all in `CASE`, `COALESCE`, `GREATEST`, `LEAST` and comparisons. DuckDB cuts them to the `SUM`'s: where no row has a `DECIMAL(9, 2)` price, `COALESCE(SUM(price), 0.1234)` is `0.1234`, and `0.12` in DuckDB.
- A `FLOAT` is computed with, and compared with a whole-number or `DECIMAL` column, as a `DOUBLE`. DuckDB rounds each result, and the other column, to 32 bits. So where `f` is `0.1`, `f * 3 = 0.3` is false, and true in DuckDB.
- `QUANTILE_CONT` at a place between two infinities of a `FLOAT` is infinity, as of a `DOUBLE`. In DuckDB the `FLOAT`'s is `NaN`.
- A float's zero may lose its minus sign: as a key of `GROUP BY` or `DISTINCT`, from `MIN`, `MAX`, `CEIL`, `MEDIAN` or a quantile, and in a JSON answer. DuckDB keeps it. The two zeros are equal, so only a division by one shows it: where the least `x` is `-0.0`, `1 / MIN(x)` is infinity, and minus infinity in DuckDB.

Rows that `ORDER BY` leaves tied can come in any order, in both.
