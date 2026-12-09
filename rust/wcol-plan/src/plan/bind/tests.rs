use super::*;
use crate::ir::ColumnKind;

/// Numbers `a` to `d`, and text `s`.
fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    };
    let mut catalog: Vec<_> = ["a", "b", "c", "d"]
        .iter()
        .map(|name| column(name, ColumnKind::Number, 2))
        .collect();
    catalog.push(column("s", ColumnKind::Text, 6));
    catalog
}

#[test]
fn a_repeated_group_key_groups_the_same_rows() {
    let repeated = "SELECT a, b, c, d, a, COUNT(*) FROM t GROUP BY a, b, c, d, a";
    assert!(columns_for_sql(repeated, &catalog()).is_ok());
}

#[test]
fn count_distinct_on_two_columns_is_rejected() {
    let sql = "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b) FROM t";
    let err = columns_for_sql(sql, &catalog()).err();
    assert!(err.is_some_and(|e| e.contains("more than one column")));
}

#[test]
fn text_aggregates_are_rejected_except_counts() {
    for sql in [
        "SELECT SUM(s) FROM t",
        "SELECT MIN(s), COUNT(*) FROM t",
        "SELECT d, MAX(s) FROM t GROUP BY d",
    ] {
        let err = columns_for_sql(sql, &catalog()).err().unwrap_or_default();
        assert!(err.contains("on text is not supported"), "{sql}: {err}");
    }
    assert!(columns_for_sql("SELECT COUNT(s), COUNT(*) FROM t", &catalog()).is_ok());
}
