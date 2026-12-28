//! Group keys that the other keys decide: left out of the group key, and computed for each
//! group once its values are final ([`GroupValue`]).

use wcol_data::catalog::PhysicalType;
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, Computed, Type, Value};
use wcol_exec::program::types::{GroupValue, Operand, SortKey, SortTarget};
use wcol_predicate::Predicate;

use crate::plan::logical::{Body, WcolLogicalPlan};
use crate::plan::physical_plan::ParquetMetadataCatalog;
use crate::plan::sql_parser::{OutputItem, OutputSource};

/// `plan` and its `output`, each group key that the other keys decide left out of the group
/// key and computed for each group after aggregation: a constant, and a key plus an integer of
/// a key that stays, where `metadata` proves that no row's sum passes the key's width (else
/// the scan computes it, to fail on the first that does, as DuckDB fails). A group is the same
/// group either way, so its rows, order and output are too; its key just has fewer parts to
/// compute, hash, move and compare. At least one key stays, since a query grouped by none has
/// one row even of no rows.
pub fn derive_keys(
    mut plan: WcolLogicalPlan,
    mut output: Vec<OutputItem>,
    metadata: &ParquetMetadataCatalog,
) -> (WcolLogicalPlan, Vec<OutputItem>) {
    let Body::Aggregate(agg) = &mut plan.body else {
        return (plan, output);
    };
    let ranged = metadata.with_computed(&plan.computed);
    let computed = &plan.computed;
    // Each key, and its value when the others decide it: a key plus names the key it reads by
    // its place among all the keys until the kept ones are known.
    let keys: Vec<(u32, Option<GroupValue>)> = (agg.group_by.iter())
        .map(|&id| (id, decided(id, computed, &agg.group_by, &ranged)))
        .collect();
    let kept: Vec<u32> = keys.iter().filter(|k| k.1.is_none()).map(|k| k.0).collect();
    // A value over the keys reads one by its place among them all, which leaving keys out moves.
    let reads_key = |value: &GroupValue| {
        let GroupValue::Apply(apply) = value else {
            return false;
        };
        matches!(apply.left, Operand::Key(_)) || matches!(apply.right, Operand::Key(_))
    };
    if kept.len() == keys.len() || kept.is_empty() || agg.computed.iter().any(reads_key) {
        return (plan, output);
    }
    let values: Option<Vec<GroupValue>> = (keys.iter().filter_map(|k| k.1))
        .map(|value| match value {
            GroupValue::KeyPlus { key, delta } => {
                let at = kept.iter().position(|&k| k == agg.group_by[key as usize])?;
                Some(GroupValue::KeyPlus {
                    key: at as u32,
                    delta,
                })
            }
            value => Some(value),
        })
        .collect();
    let Some(values) = values else {
        return (plan, output);
    };
    let first = agg.aggregates.len() + agg.computed.len();
    let derived: Vec<u32> = keys.iter().filter(|k| k.1.is_some()).map(|k| k.0).collect();
    let place = |id: u32| match derived.iter().position(|&d| d == id) {
        Some(at) => Some(OutputSource::Aggregate((first + at) as u32)),
        None => kept
            .iter()
            .position(|&k| k == id)
            .map(|at| OutputSource::Key(at as u32)),
    };
    for item in &mut output {
        if let OutputSource::Key(position) = item.source {
            if let Some(source) = agg
                .group_by
                .get(position as usize)
                .and_then(|&id| place(id))
            {
                item.source = source;
            }
        }
    }
    plan.sort = sort_by_kept(std::mem::take(&mut plan.sort), &keys, &agg.group_by);
    let read: Vec<u32> = (agg.aggregates.iter().filter_map(|a| a.column()))
        .chain(plan.filter.iter().flat_map(Predicate::columns))
        .chain(kept.iter().copied())
        .collect();
    // The scan no longer computes the columns that no kept key, aggregate or filter reads,
    // from the last: columns are numbered in order, and each reads only ones before it, so
    // one before another stays.
    let unread = computed.iter().rev().take_while(|c| !read.contains(&c.id));
    let kept_computed = computed.len() - unread.count();
    agg.group_by = kept;
    agg.computed.extend(values);
    plan.computed.truncate(kept_computed);
    (plan, output)
}

/// The value of group key `id`, one of `group_by`, where the other keys decide it: a constant,
/// and another key plus or minus a constant, where `ranged`, the statistics of `computed`'s
/// columns too, has the sum's range, so that none passes its width.
fn decided(
    id: u32,
    computed: &[Computed],
    group_by: &[u32],
    ranged: &ParquetMetadataCatalog,
) -> Option<GroupValue> {
    let expr = |id: u32| computed.iter().find(|c| c.id == id).map(|c| &c.expr);
    let constant = |id: u32| match *expr(id)? {
        ColumnExpr::Constant(Value::Int(value)) => Some(value),
        _ => None,
    };
    // An integer cast to a BIGINT is the same integer.
    let uncast = |id: u32| match expr(id) {
        Some(&ColumnExpr::Cast {
            column,
            to: CastTo::Int64,
        }) => match ranged.physical(column) {
            Some(PhysicalType::Int32 | PhysicalType::Int64) => column,
            _ => id,
        },
        _ => id,
    };
    match *expr(id)? {
        ColumnExpr::Constant(Value::Int(value)) => Some(GroupValue::Constant(value)),
        ColumnExpr::Arith {
            op: op @ (ArithOp::Add | ArithOp::Sub),
            left,
            right,
            of: Type::Int,
        } => {
            let (column, delta) = match (op, constant(left), constant(right)) {
                (ArithOp::Add, None, Some(k)) => (left, k),
                (ArithOp::Add, Some(k), None) => (right, k),
                (_, None, Some(k)) => (left, k.checked_neg()?),
                _ => return None,
            };
            let column = uncast(column);
            let proven = ranged.leaf(id).and_then(|leaf| leaf.min_i64);
            let derived = matches!(
                expr(column),
                Some(ColumnExpr::Constant(_) | ColumnExpr::Arith { .. })
            );
            let key = group_by.iter().position(|&k| k == column)?;
            (proven.is_some() && !derived).then_some(GroupValue::KeyPlus {
                key: key as u32,
                delta,
            })
        }
        _ => None,
    }
}

/// `sort` by the keys that stay, of `keys`, each of `group_by` and its value where the others
/// decide it. A key plus an integer orders as its key does, NULLs too, and a constant orders
/// nothing; a later sort key on a column an earlier one sorts decides nothing either. So the
/// order stays on group keys, which a reducer can rank by.
fn sort_by_kept(
    sort: Vec<SortKey>,
    keys: &[(u32, Option<GroupValue>)],
    group_by: &[u32],
) -> Vec<SortKey> {
    let mut kept: Vec<SortKey> = Vec::with_capacity(sort.len());
    for mut key in sort {
        if let SortTarget::Column(id) = key.target {
            match keys.iter().find(|k| k.0 == id).and_then(|k| k.1) {
                Some(GroupValue::KeyPlus { key: at, .. }) => {
                    key.target = SortTarget::Column(group_by[at as usize])
                }
                Some(GroupValue::Constant(_)) => continue,
                Some(GroupValue::AddMultiple(_) | GroupValue::Apply(_)) | None => {}
            }
        }
        if kept.iter().all(|earlier| earlier.target != key.target) {
            kept.push(key);
        }
    }
    kept
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::physical_plan::LeafStats;
    use crate::plan::sql_parser::{break_ties_at_limit, parse_query, plan_query, Column, Numbers};
    use wcol_data::catalog::ColumnKind;
    use wcol_exec::program::types::KeyOrder;

    /// `ClientIP` (an INT32 of `ip`'s range) and `URL`, planned as a query is.
    fn derived(sql: &str, ip: Option<(i64, i64)>) -> (WcolLogicalPlan, Vec<OutputItem>) {
        let columns = [
            ("ClientIP", ColumnKind::Number, PhysicalType::Int32),
            ("URL", ColumnKind::Text, PhysicalType::ByteArray),
        ];
        let table: Vec<Column> = (columns.iter())
            .map(|&(name, kind, _)| Column {
                name,
                kind,
                numbers: (kind == ColumnKind::Number).then_some(Numbers::Int64),
                print: wcol_exec::program::result_columns::Print::Plain,
                side: None,
                read: true,
            })
            .collect();
        let metadata = ParquetMetadataCatalog {
            leaves: (columns.iter())
                .zip([ip, None])
                .map(|(column, range)| LeafStats {
                    min_i64: range.map(|r| r.0),
                    max_i64: range.map(|r| r.1),
                    ..LeafStats::of(column.2)
                })
                .collect(),
            ..ParquetMetadataCatalog::default()
        };
        let query = parse_query(sql).unwrap();
        let (plan, output) = plan_query(&query, &table).unwrap();
        let plan = break_ties_at_limit(plan, &output).unwrap();
        derive_keys(plan, output, &metadata)
    }

    fn sources(output: &[OutputItem]) -> Vec<OutputSource> {
        output.iter().map(|item| item.source).collect()
    }

    fn targets(plan: &WcolLogicalPlan) -> Vec<SortTarget> {
        plan.sort.iter().map(|key: &SortKey| key.target).collect()
    }

    /// Keys a kept key plus an integer, or a constant, decides are computed for each group;
    /// the scan computes none of them, and the order and output read them where they are.
    #[test]
    fn keys_the_others_decide_are_computed_after_aggregation() {
        let sql = "SELECT ClientIP, ClientIP - 1, ClientIP - 2, COUNT(*) AS c FROM hits \
                   GROUP BY ClientIP, ClientIP - 1, ClientIP - 2 ORDER BY c DESC LIMIT 10";
        let (plan, output) = derived(sql, Some((-5, 5)));
        let agg = plan.aggregate().unwrap();
        assert_eq!(agg.group_by, vec![0]);
        let plus = |delta| GroupValue::KeyPlus { key: 0, delta };
        assert_eq!(agg.computed, vec![plus(-1), plus(-2)]);
        assert!(plan.computed.is_empty(), "{:?}", plan.computed);
        let (key, at) = (OutputSource::Key, OutputSource::Aggregate);
        assert_eq!(sources(&output), vec![key(0), at(1), at(2), at(0)]);
        let (column, by) = (SortTarget::Column, SortTarget::Aggregate);
        assert_eq!(targets(&plan), vec![by(0), column(0)]);
        // Added to in 64 bits, as DataFusion does.
        let wide = "SELECT ClientIP, CAST(ClientIP AS BIGINT) - 1, COUNT(*) FROM hits \
                    GROUP BY ClientIP, CAST(ClientIP AS BIGINT) - 1";
        let (plan, _) = derived(wide, Some((i64::from(i32::MIN), 5)));
        assert_eq!(plan.aggregate().unwrap().group_by, vec![0]);
        assert_eq!(plan.aggregate().unwrap().computed, vec![plus(-1)]);
        assert!(plan.computed.is_empty(), "{:?}", plan.computed);
        // Ordered by a derived key, the groups order by the key it adds to, which a reducer
        // ranks by, and once by it.
        let sql = "SELECT ClientIP - 1, ClientIP, COUNT(*) AS c FROM hits \
                   GROUP BY ClientIP - 1, ClientIP ORDER BY c DESC LIMIT 10";
        let (plan, output) = derived(sql, Some((-5, 5)));
        assert_eq!(plan.aggregate().unwrap().group_by, vec![0]);
        assert_eq!(sources(&output), vec![at(1), key(0), at(0)]);
        assert_eq!(targets(&plan), vec![by(0), column(0)]);

        let sql = "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10";
        let (plan, output) = derived(sql, None);
        let agg = plan.aggregate().unwrap();
        assert_eq!(agg.group_by, vec![1]);
        assert_eq!(agg.computed, vec![GroupValue::Constant(1)]);
        assert!(plan.computed.is_empty());
        assert_eq!(sources(&output), vec![at(1), key(0), at(0)]);
        assert_eq!(targets(&plan), vec![by(0), column(1)]);
    }

    /// A key plus an integer stays a key, which the scan computes and checks on every row,
    /// where the statistics leave its sum unproven, or where nothing else stays; a key that
    /// only a constant would decide stays too, since a query grouped by none has one row.
    #[test]
    fn a_key_stays_where_deriving_it_could_change_an_answer() {
        let sql =
            "SELECT ClientIP, ClientIP - 1, COUNT(*) FROM hits GROUP BY ClientIP, ClientIP - 1";
        let near = i64::from(i32::MIN);
        for ip in [None, Some((near, 0))] {
            let (plan, output) = derived(sql, ip);
            assert_eq!(plan.aggregate().unwrap().group_by, vec![0, 4], "{ip:?}");
            assert_eq!(plan.computed.len(), 2);
            let (key, at) = (OutputSource::Key, OutputSource::Aggregate);
            assert_eq!(sources(&output), vec![key(0), key(1), at(0)]);
        }
        let sql = "SELECT 1, COUNT(*) FROM hits GROUP BY 1";
        let (plan, _) = derived(sql, None);
        assert_eq!(plan.aggregate().unwrap().group_by, vec![3]);
        // An aggregate of a derived key still reads its column, which the scan computes.
        let sql = "SELECT ClientIP, ClientIP + 1000, MIN(ClientIP + 1000) FROM hits \
                   GROUP BY ClientIP, ClientIP + 1000";
        let (plan, _) = derived(sql, Some((0, 9)));
        let agg = plan.aggregate().unwrap();
        assert_eq!(agg.group_by, vec![0]);
        let plus = GroupValue::KeyPlus {
            key: 0,
            delta: 1000,
        };
        assert_eq!(agg.computed, vec![plus]);
        assert_eq!(plan.computed.len(), 2);
    }

    /// A sort key the kept keys decide sorts by the key it is read from, once; a constant
    /// sorts nothing.
    #[test]
    fn a_sort_stays_on_the_kept_keys() {
        let by = |column, descending| SortKey {
            target: SortTarget::Column(column),
            order: KeyOrder {
                descending,
                nulls_first: false,
            },
        };
        let plus = GroupValue::KeyPlus { key: 0, delta: 1 };
        let keys = [
            (7, None),
            (8, Some(plus)),
            (9, Some(GroupValue::Constant(3))),
        ];
        let group_by = [7, 8, 9];
        let sort = vec![by(9, false), by(8, true), by(7, false)];
        assert_eq!(sort_by_kept(sort, &keys, &group_by), [by(7, true)]);
        let other = vec![by(2, false), by(7, false)];
        assert_eq!(sort_by_kept(other.clone(), &keys, &group_by), other);
    }
}
