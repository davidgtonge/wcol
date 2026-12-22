use crate::plan::sql_parser::unnest::tests::{refuses, rewrites};

const WITH: &str = "WITH r AS (SELECT k, d, COUNT(*) AS n FROM t GROUP BY k, d)";

/// The rows before one are one fewer than its rank, and none before a NULL, which compares with
/// nothing.
#[test]
fn a_count_of_the_rows_before_one_is_its_rank() {
    rewrites(
        &format!(
            "{WITH} SELECT *, 1 + (SELECT COUNT(*) FROM r i WHERE i.k = o.k AND i.n > o.n) AS p \
             FROM r o WHERE o.d > 1"
        ),
        &format!(
            "{WITH} SELECT k, d, n, 1 + CASE WHEN o.k IS NULL THEN 0 WHEN o.n IS NULL THEN 0 ELSE \
             \"#r0\" - 1 END AS p FROM (SELECT k, d, n, rank() OVER (PARTITION BY k ORDER BY n \
             DESC) AS \"#r0\" FROM r) o WHERE o.d > 1"
        ),
    );
    rewrites(
        &format!(
            "{WITH} SELECT o.d FROM r o WHERE (SELECT COUNT(DISTINCT i.n) FROM r i WHERE o.n > \
             i.n) < 3"
        ),
        &format!(
            "{WITH} SELECT o.d FROM (SELECT k, d, n, dense_rank() OVER (ORDER BY n) AS \"#r0\" \
             FROM r) o WHERE CASE WHEN o.n IS NULL THEN 0 ELSE \"#r0\" - 1 END < 3"
        ),
    );
}

/// By a second column among rows alike in the first: where a row's own is NULL, only those the
/// first puts before it are.
#[test]
fn a_count_of_the_rows_before_one_in_two_columns_ranks_by_both() {
    rewrites(
        &format!(
            "{WITH} SELECT o.d FROM r o WHERE (SELECT COUNT(*) FROM r i WHERE i.k = o.k AND (i.n \
             > o.n OR (i.d < o.d AND i.n = o.n))) < 3"
        ),
        &format!(
            "{WITH} SELECT o.d FROM (SELECT k, d, n, rank() OVER (PARTITION BY k ORDER BY n DESC) \
             AS \"#r0\", rank() OVER (PARTITION BY k ORDER BY n DESC, d) AS \"#r1\" FROM r) o \
             WHERE CASE WHEN o.k IS NULL THEN 0 WHEN o.n IS NULL THEN 0 WHEN o.d IS NULL THEN \
             \"#r0\" - 1 ELSE \"#r1\" - 1 END < 3"
        ),
    );
}

/// Rows it filters, or ties, are not a rank's.
#[test]
fn a_count_of_other_rows_is_no_rank() {
    for counted in [
        "SELECT COUNT(*) FROM r i WHERE i.k = o.k AND i.n > o.n AND i.d > 1",
        "SELECT COUNT(*) FROM r i WHERE i.k = o.k AND i.n >= o.n",
        "SELECT COUNT(*) FROM r i WHERE i.k = o.d AND i.n > o.n",
        "SELECT COUNT(*) FROM r i WHERE i.k = o.k AND i.n > o.d",
        "SELECT COUNT(i.d) FROM r i WHERE i.k = o.k AND i.n > o.n",
        "SELECT COUNT(DISTINCT i.d) FROM r i WHERE i.k = o.k AND i.n > o.n",
        "SELECT COUNT(*) + SUM(i.n) FROM r i WHERE i.k = o.k AND i.n > o.n",
        "SELECT COUNT(*) FROM r i WHERE i.k = o.k AND (i.n > o.n OR i.d < o.d)",
        "SELECT COUNT(*) FROM t i WHERE i.k = o.k AND i.n > o.n",
    ] {
        refuses(
            &format!("{WITH} SELECT o.d, ({counted}) AS c FROM r o"),
            "but on equalities",
        );
    }
}
