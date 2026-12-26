use super::super::parse_query;
use super::*;

/// A JOIN that is a side of another nests queries too, in its sides and in its ON: both walks
/// find them, [`nested_mut`] in the order the parser numbered them.
#[test]
fn finds_the_queries_of_a_join_that_is_a_side_of_another() {
    let sql = "SELECT * FROM a JOIN (SELECT 1 AS k) s ON s.k = a.k AND a.k IN (SELECT 2) \
               JOIN (SELECT 3 AS k) u ON u.k = a.k AND EXISTS (SELECT 4) \
               JOIN b ON b.k = a.k WHERE a.k > (SELECT 5)";
    let mut query = parse_query(sql).expect("parses");
    let (numbers, all): (Vec<_>, Vec<_>) = nested_mut(&mut query)
        .into_iter()
        .map(|(id, nested)| (id.copied(), nested.clone()))
        .unzip();
    assert_eq!(numbers, [0, 1, 2, 3, 4].map(Some));
    let found = nested(&query);
    assert_eq!(found.len(), all.len());
    assert!(all.iter().all(|nested| found.contains(&nested)));
}
