use super::super::{parse_query, Names};
use super::{by_all, read, Alike, SPACES};

const COLUMNS: [(&str, Alike); 6] = [
    ("id", Alike::Yes),
    ("url", Alike::Yes),
    ("at", Alike::Yes),
    ("day", Alike::Date),
    ("price", Alike::Double),
    ("total", Alike::No),
];

/// `sql` of Trino's is `expected` of WCOL's own.
fn means(sql: &str, expected: &str) {
    let made_up = Names::default();
    let mut query = parse_query(sql).unwrap();
    assert_eq!(read(&mut query, &COLUMNS, &made_up), Ok(()), "{sql}");
    assert_eq!(query, parse_query(expected).unwrap(), "{sql}");
}

#[test]
fn a_group_or_order_by_all_is_told_from_a_column_in_quotes() {
    assert!(by_all("SELECT id FROM t GROUP BY All"));
    assert!(by_all("SELECT id FROM t ORDER BY All DESC"));
    for sql in [
        r#"SELECT "all" FROM t GROUP BY "all""#,
        "SELECT id FROM t GROUP BY id UNION ALL SELECT 'group by all'",
    ] {
        assert!(!by_all(sql), "{sql}");
    }
}

fn refused(sql: &str, columns: &[(&str, Alike)]) -> Result<(), &'static str> {
    read(&mut parse_query(sql).unwrap(), columns, &Names::default())
}

#[test]
fn reads_what_means_the_same_as_it_is() {
    for sql in [
        "SELECT url, COUNT(*) AS n FROM t WHERE id > 1.5 GROUP BY url ORDER BY n DESC LIMIT 10",
        "SELECT url FROM t WHERE url LIKE '%a%' AND day >= DATE '2020-01-01'",
        "SELECT date_trunc('hour', at) AS h, SUM(price) AS s FROM t GROUP BY 1 ORDER BY 1",
        "SELECT AVG(id) / 100 AS a, price / 2 AS b, id % 10 AS c FROM t",
        "SELECT COUNT(DISTINCT url) AS n, MAX(at) AS last, MIN(id) AS first FROM t",
        "WITH w AS (SELECT url, COUNT(price) AS n FROM t GROUP BY url) SELECT url FROM w WHERE n > 5",
        "SELECT a.id AS id FROM t a LEFT JOIN t b ON a.id = b.id WHERE b.url IS NULL",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY url ORDER BY at) AS r FROM t",
        "SELECT CASE id WHEN 1 THEN 'one' ELSE url END AS name FROM t",
        "SELECT id IS DISTINCT FROM 1.5 AS a FROM t WHERE url IS NOT DISTINCT FROM 'x'",
        "SELECT round(price, 2) AS r, round(id) AS i, concat_ws('-', url, url) AS c FROM t",
        "SELECT CAST('2020-01-01 10:00:00.123' AS TIMESTAMP) AS a FROM t",
        "SELECT 1 AS a, 'x' AS b, DATE '2024-01-01' AS c WHERE 1 < 2",
        // Numbers, though of dates.
        "SELECT SUM(CASE WHEN day > DATE '2020-01-01' THEN 1 END) - \
         MAX(CASE WHEN day IS NULL THEN 1 END) AS a FROM t",
        "SELECT a - b AS c FROM (SELECT extract('year', day) AS a, COUNT(day) AS b FROM t \
         GROUP BY 1) AS s",
        "SELECT CASE WHEN day > DATE '2020-01-01' THEN 1 ELSE 2 END - 1 AS a FROM t",
        "SELECT extract('day', day) + 1 AS a, coalesce(id, length(url)) - 1 AS b, \
         row_number() OVER (PARTITION BY day ORDER BY id) - 1 AS c FROM t",
    ] {
        means(sql, sql);
    }
}

#[test]
fn reads_a_named_window_as_the_one_written() {
    means(
        "SELECT id, RANK() OVER w AS r FROM t WINDOW w AS (PARTITION BY url ORDER BY at)",
        "SELECT id, RANK() OVER (PARTITION BY url ORDER BY at) AS r FROM t",
    );
}

#[test]
fn reads_trinos_names() {
    means(
        "SELECT CAST(extract('day', day) AS bigint) + 1 AS a FROM t",
        "SELECT CAST(round(extract('day', day)) AS bigint) + 1 AS a FROM t",
    );
    for (sql, expected) in [
        ("day_of_week(at)", "extract('isodow', at)"),
        ("EXTRACT(DOW FROM at)", "extract('isodow', at)"),
        ("day_of_year(day)", "extract('doy', day)"),
        ("week_of_year(at)", "extract('week', at)"),
        ("day_of_month(at)", "extract('day', at)"),
        ("month(at)", "extract('month', at)"),
        ("EXTRACT(YEAR FROM day)", "extract('year', day)"),
        ("to_unixtime(at) / 60", "epoch(at) / 60"),
        ("date(at)", "CAST(at AS date)"),
        ("mod(id, 10)", "id % 10"),
        ("approx_distinct(url)", "APPROX_COUNT_DISTINCT(url)"),
        ("arbitrary(url)", "ANY_VALUE(url)"),
        ("count_if(id > 1)", "COUNT(CASE WHEN id > 1 THEN 1 END)"),
        ("bool_or(id > 1)", "BOOL_OR(id > 1)"),
        ("date_trunc('hour', at)", "date_trunc('hour', at)"),
        ("trim(url, 'x')", "trim(url, 'x')"),
        (
            "regexp_replace(url, '[0-9]', '<$0>')",
            "regexp_replace(url, '[0-9]', '<\\0>', 'g')",
        ),
        (
            "regexp_replace(url, 'a')",
            "regexp_replace(url, 'a', '', 'g')",
        ),
        (
            "regexp_extract(url, 'a(b)', 1)",
            "CASE WHEN regexp_matches(url, 'a(b)')
             THEN regexp_replace(url, '(?s:^.*?)(?:a(b))(?s:.*$)', '\\1') END",
        ),
        (
            "regexp_count(url, 'a')",
            "length(regexp_replace(url, 'a', '\\0#', 'g')) - length(url)",
        ),
        ("trim(LEADING 'x' FROM url)", "ltrim(url, 'x')"),
        (
            "date_diff('DAY', date(at), day)",
            "date_sub('day', CAST(at AS date), day)",
        ),
        (
            "date_diff('hour', at, t.at)",
            "date_sub('hour', date_trunc('millisecond', at), date_trunc('millisecond', t.at))",
        ),
        (
            "date_trunc('month', day)",
            "CAST(date_trunc('month', day) AS date)",
        ),
        (
            "date_trunc('YEAR', date(at))",
            "CAST(date_trunc('year', CAST(at AS date)) AS date)",
        ),
    ] {
        let of = |expr: &str| format!("SELECT {expr} AS x FROM t");
        means(&of(sql), &of(expected));
    }
}

#[test]
fn finds_a_pattern_as_joni_does() {
    means(
        r"SELECT id FROM t WHERE NOT regexp_like(url, 'a\.html$')",
        r"SELECT id FROM t WHERE NOT regexp_matches(url, 'a\.html(?:\n?\z)')",
    );
}

#[test]
fn a_trim_strips_line_breaks() {
    means(
        "SELECT rtrim(url) AS x FROM t",
        &format!("SELECT rtrim(url, '{SPACES}') AS x FROM t"),
    );
}

#[test]
fn a_null_argument_makes_the_answer_null() {
    for (sql, expected) in [
        ("concat(url, '-', url)", "url || '-' || url"),
        (
            "greatest(id, 1)",
            "CASE WHEN id IS NOT NULL THEN greatest(id, 1) END",
        ),
        (
            "least(at, t.at)",
            "CASE WHEN at IS NOT NULL AND t.at IS NOT NULL THEN least(at, t.at) END",
        ),
        ("greatest(1, 2)", "greatest(1, 2)"),
    ] {
        let of = |expr: &str| format!("SELECT {expr} AS x FROM t");
        means(&of(sql), &of(expected));
    }
}

#[test]
fn a_cast_to_an_integer_rounds_a_tie_away_from_zero() {
    let sql = "SELECT id FROM t GROUP BY id HAVING CAST(AVG(price) AS BIGINT) IN (1, 2)";
    let expected =
        "SELECT id FROM t GROUP BY id HAVING CAST(round(AVG(price)) AS BIGINT) IN (1, 2)";
    // An average may be one of doubles, which no comparison may be of.
    assert!(refused(sql, &COLUMNS).is_err());
    let of_ids = |sql: &str| sql.replace("price", "id");
    means(&of_ids(sql), &of_ids(expected));
    means(
        "SELECT CAST(price AS INTEGER) AS c FROM t",
        "SELECT CAST(round(price) AS INTEGER) AS c FROM t",
    );
}

/// A `||` takes no date or time, whose text there is another; of a text or an integer it is the cast.
#[test]
fn a_cast_to_varchar_is_of_a_text_or_an_integer() {
    means(
        "SELECT CAST(id AS VARCHAR) AS c FROM t",
        "SELECT CAST(id || '' AS VARCHAR) AS c FROM t",
    );
}

#[test]
fn names_columns_by_their_places() {
    for (sql, expected) in [
        (
            "SELECT url, COUNT(*), id + 1 FROM t GROUP BY url, id + 1",
            "SELECT url, COUNT(*) AS _col1, id + 1 AS _col2 FROM t GROUP BY url, id + 1",
        ),
        (
            "SELECT id + 1 FROM t UNION ALL SELECT id FROM u",
            "SELECT id + 1 AS _col0 FROM t UNION ALL SELECT id FROM u",
        ),
    ] {
        let made_up = Names::default();
        let mut query = parse_query(sql).unwrap();
        let alike = [("id", Alike::Yes), ("url", Alike::Yes)];
        assert_eq!(read(&mut query, &alike, &made_up), Ok(()), "{sql}");
        assert_eq!(query, parse_query(expected).unwrap(), "{sql}");
    }
}

#[test]
fn a_cast_names_its_type_as_trino_does() {
    for to in ["float8", "int4", "text", "datetime", "DECIMAL(10, 2)"] {
        let sql = format!("SELECT CAST('2020-01-01' AS {to}) AS c FROM t");
        let why = "a cast but to INTEGER, BIGINT, DOUBLE, BOOLEAN, VARCHAR, DATE or TIMESTAMP";
        assert_eq!(refused(&sql, &COLUMNS), Err(why), "{to}");
    }
    let sql = "SELECT CAST('2020-01-01' AS TIMESTAMP WITH TIME ZONE) AS c FROM t";
    let why = "a TIMESTAMP with a time zone, there of milliseconds";
    assert_eq!(refused(sql, &COLUMNS), Err(why));
}

#[test]
fn says_what_may_differ() {
    for (sql, why) in [
        (
            "SELECT FIRST_VALUE(id IGNORE NULLS) OVER (ORDER BY id) AS h FROM t",
            "IGNORE NULLS inside a call",
        ),
        ("SELECT id / 2 AS h FROM t", "a division"),
        ("SELECT price / id AS h FROM t", "a division"),
        ("SELECT SUM(id) / 0 AS h FROM t", "a division"),
        ("SELECT id % id AS h FROM t", "a remainder"),
        ("SELECT id * 1.1 AS x FROM t", "decimals"),
        ("SELECT DATE '2020-01-02' - 7 AS x FROM t", "a DATE"),
        // There neither is a number added to a DATE.
        ("SELECT day + 1 AS x FROM t", "a DATE"),
        ("SELECT MAX(day) - 1 AS x FROM t", "a DATE"),
        ("SELECT date_trunc('month', day) - 1 AS x FROM t", "a DATE"),
        ("SELECT greatest(day, day) - 1 AS x FROM t", "may be a DATE"),
        (
            "SELECT lag(day) OVER (ORDER BY id) + 1 AS x FROM t",
            "may be a DATE",
        ),
        (
            "SELECT 1 + a AS x FROM (SELECT MAX(day) AS a FROM t) AS s",
            "may be a DATE",
        ),
        // There the days between two DATEs are an INTERVAL.
        ("SELECT day - day AS x FROM t", "a DATE"),
        ("SELECT MAX(day) - MIN(day) AS x FROM t", "a DATE"),
        (
            "SELECT coalesce(day, day) - CASE WHEN id > 1 THEN day END AS x FROM t",
            "may be a DATE",
        ),
        (
            "SELECT a - b AS x FROM (SELECT day AS a, date(at) AS b FROM t) AS s",
            "may be a DATE",
        ),
        ("SELECT id FROM t WHERE price > 5", "comparison of doubles"),
        (
            "SELECT id FROM t WHERE price IS DISTINCT FROM 5",
            "comparison of doubles",
        ),
        ("SELECT MAX(price) AS m FROM t", "greatest of doubles"),
        ("SELECT EXTRACT(EPOCH FROM at) AS d FROM t", "a function"),
        ("SELECT APPROX_COUNT_DISTINCT(id) AS n FROM t", "a function"),
        ("SELECT date_trunc('hour', day) AS m FROM t", "a DATE_TRUNC"),
        (
            "SELECT GREATEST(price, 1) AS g FROM t",
            "greatest of doubles",
        ),
        (
            "SELECT GREATEST((SELECT MAX(id) FROM t), 1) AS g FROM t",
            "of a subquery",
        ),
        ("SELECT mod(id, id) AS m FROM t", "a remainder"),
        ("SELECT round(id, -1) AS r FROM t", "a function"),
        (
            r"SELECT id FROM t WHERE regexp_like(url, '\bword')",
            "a regular expression",
        ),
        ("SELECT id FROM t WHERE regexp_like(url, url)", "a function"),
        (
            "SELECT regexp_replace(url, 'x*', '-') AS r FROM t",
            "may be empty",
        ),
        (
            "SELECT regexp_extract((SELECT MAX(url) FROM t), 'x') AS r FROM t",
            "of a subquery",
        ),
        ("SELECT regexp_split(url, 'x') AS r FROM t", "a function"),
        ("SELECT md5(url) AS h FROM t", "MD5(text) runs"),
        ("SELECT TRIM(url, url) AS c FROM t", "a function"),
        ("SELECT date_diff('dow', at, at) AS d FROM t", "a function"),
        ("SELECT date_sub('day', at, at) AS d FROM t", "a function"),
        ("SELECT STDDEV(id) AS s FROM t", "a variance"),
        ("SELECT CORR(id, id) AS s FROM t", "a variance"),
        ("SELECT MEDIAN(id) AS m FROM t", "a variance"),
        (
            "SELECT url, COUNT(*) AS n FROM t GROUP BY ROLLUP (url)",
            "GROUPING SETS",
        ),
        (
            "SELECT id FROM t a JOIN t b USING (id)",
            "a JOIN with USING",
        ),
        ("SELECT a.* FROM t a", "a * of one table"),
        (
            "SELECT id FROM t WHERE regexp_matches(url, 'a')",
            "a function",
        ),
        ("SELECT CAST(id AS SMALLINT) AS c FROM t", "a cast"),
        ("SELECT CAST(at AS TIMESTAMP) AS c FROM t", "a cast"),
        (
            "SELECT CAST('2020-01-01 10:00:00.1234' AS TIMESTAMP) AS c FROM t",
            "a cast",
        ),
        ("SELECT id AS _col1 FROM t", "an alias"),
        ("SELECT SUM(total) AS s FROM t", "unlike type"),
        ("SELECT * FROM t", "unlike type"),
        ("SELECT lower(url) AS url FROM t", "an alias"),
        (
            "SELECT n + 1 AS n FROM (SELECT COUNT(*) AS n FROM t) AS s ORDER BY n + 1",
            "an alias",
        ),
        (
            "SELECT n AS n, id AS n FROM (SELECT COUNT(*) AS n FROM t) AS s",
            "an alias",
        ),
        (
            "SELECT a.id AS id, b.id AS id FROM t a JOIN t b ON a.url = b.url ORDER BY id DESC",
            "ORDER BY a name",
        ),
        (
            "SELECT a.id, b.id AS id FROM t a JOIN t b ON a.url = b.url \
             ORDER BY a.url, ID NULLS FIRST",
            "ORDER BY a name",
        ),
        (
            "SELECT DISTINCT ON (url) id FROM t ORDER BY url, id",
            "QUALIFY",
        ),
        ("SELECT id FROM t semi JOIN t b ON t.id = b.id", "SEMI"),
        ("SELECT id FROM t UNION SELECT id FROM t", "set operation"),
        (
            "SELECT x FROM (SELECT id FROM t) AS s (x)",
            "list of column names",
        ),
        // Through an alias, a subquery's value and a list of them.
        (
            "SELECT p FROM (SELECT price * 2 AS p FROM t) AS s WHERE p > 5",
            "comparison of doubles",
        ),
        (
            "SELECT date_trunc('year', d) AS y FROM (SELECT day AS d FROM t) AS s",
            "a DATE_TRUNC",
        ),
        (
            "SELECT date_trunc('year', d) AS y FROM (SELECT date(at) AS d FROM t) AS s",
            "a DATE_TRUNC",
        ),
        (
            "SELECT id FROM t WHERE id < (SELECT SUM(price) FROM t)",
            "comparison of doubles",
        ),
        (
            "SELECT id FROM t WHERE id IN (SELECT price FROM t)",
            "comparison of doubles",
        ),
        // In every place a query may be.
        (
            "SELECT id FROM t WHERE EXISTS (SELECT id / 2 AS h FROM t)",
            "a division",
        ),
        (
            "SELECT 1 AS o FROM t a JOIN t b ON a.id = b.id / 2 JOIN t c ON a.id = c.id",
            "a division",
        ),
        (
            "WITH w AS (SELECT id / 2 AS h FROM t) SELECT h FROM w",
            "a division",
        ),
        (
            "WITH w AS (SELECT COUNT(*) FROM t) SELECT * FROM (SELECT * FROM w) AS s",
            "unlike type",
        ),
    ] {
        let found = refused(sql, &COLUMNS);
        assert!(
            found.as_ref().is_err_and(|found| found.contains(why)),
            "{sql}: {found:?}"
        );
    }
    let of = [("id", Alike::Yes)];
    let sql = "WITH w AS (SELECT COUNT(*) FROM t) SELECT * FROM (SELECT * FROM w) AS s";
    assert!(refused(sql, &of).is_err());
}
