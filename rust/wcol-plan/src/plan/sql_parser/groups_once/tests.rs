use super::super::order_joins::tests::{arranged, arranged_with};
use super::super::walk::nested_mut;
use super::*;

/// `query`, none of the queries nested in it numbered, as a rewrite leaves those it makes.
fn unnumbered<'a>(mut query: Written<'a>) -> Written<'a> {
    fn clear(query: &mut Written<'_>) {
        for (id, nested) in nested_mut(query) {
            id.into_iter().for_each(|id| *id = 0);
            clear(nested);
        }
    }
    clear(&mut query);
    query
}

/// TPC-H's eleventh question, as if it were written with a WITH query.
#[test]
fn a_value_over_its_readers_rows_is_added_up_from_their_groups() {
    let names = Names::default();
    let of = "FROM supplier, nation WHERE sn = nk AND nr = 7";
    let asked = format!(
        "SELECT sk, SUM(sn) AS s {of} GROUP BY sk \
         HAVING SUM(sn) > (SELECT SUM(sn) + COUNT(nr) {of}) ORDER BY s DESC LIMIT 5"
    );
    // Its joins' order, sets and lookups are those of the WITH query as written.
    let as_if = format!(
        r##"WITH "#t1" AS (SELECT sk, SUM(sn) AS s, COUNT(nr) AS "#k2" {of} GROUP BY sk)
            SELECT sk AS sk, s AS s FROM "#t1"
            WHERE s > (SELECT SUM(s) + CAST(SUM("#k2") AS BIGINT) FROM "#t1")
            ORDER BY s DESC LIMIT 5"##
    );
    let [asked, as_if] = [&asked, &as_if].map(|sql| unnumbered(arranged(sql, &names)));
    assert_eq!(asked, as_if);
}

#[test]
fn a_value_over_other_rows_is_not() {
    for (of, value) in [
        // Of other rows, or fewer.
        (
            "supplier, nation WHERE sn = nk",
            "SELECT SUM(sn) FROM supplier, nation WHERE sn = nk AND nr = 7",
        ),
        (
            "supplier, nation WHERE sn = nk",
            "SELECT SUM(sn) FROM supplier",
        ),
        (
            "supplier, nation WHERE sn = nk",
            "SELECT sn FROM supplier, nation WHERE sn = nk LIMIT 1",
        ),
        // No sum of groups' own.
        (
            "supplier, nation WHERE sn = nk",
            "SELECT AVG(sn) FROM supplier, nation WHERE sn = nk",
        ),
        (
            "supplier, nation WHERE sn = nk",
            "SELECT COUNT(DISTINCT sn) FROM supplier, nation WHERE sn = nk",
        ),
        // A scan of one table costs little beside writing its groups.
        (
            "lineitem WHERE lw = 7",
            "SELECT SUM(ls) FROM lineitem WHERE lw = 7",
        ),
    ] {
        let key = if of.starts_with("lineitem") {
            "lo"
        } else {
            "sk"
        };
        let sql = format!("SELECT {key}, ({value}) AS v FROM {of} GROUP BY {key}");
        for graph_rows in [Some(100_000), None] {
            let names = Names::default();
            let query = arranged_with(&sql, &names, graph_rows);
            assert!(query.from.with.is_empty(), "{sql}");
        }
    }
}
