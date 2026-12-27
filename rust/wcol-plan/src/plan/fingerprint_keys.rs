//! A few of a text key's most counted groups, grouped by the text's fingerprint.
//!
//! `SELECT text, COUNT(*) … GROUP BY text ORDER BY c DESC LIMIT k` moves every row's text
//! through the group tables, and their spill, to print `k` of them. So the query runs as two
//! graphs, as a late read does ([`crate::plan::late_rows`]):
//!
//! 1. The same aggregate, grouped by the text's 128-bit fingerprint, two integers the scan
//!    computes ([`ColumnExpr::Fingerprint`]), in place of the text. Each group also keeps the
//!    least row id of its rows.
//! 2. Scans read the text back for the `k` winners' row ids. The root puts it beside their
//!    counts, which the first graph's rows hold (`CoordinatorStep::RowsById`'s `beside`), and
//!    orders those few rows as the query's one graph would, by its keys and then its text.
//!
//! Two texts that share a fingerprint are counted as one group: the answer is exact but for
//! that, a chance of about `groups² / 2^129`. The first graph orders groups tied on the
//! query's keys by fingerprint, not by text, so the query's own order must be by its counts
//! alone, and the first graph picks one group more than the limit takes: where that one ties
//! with the last taken, which groups the text's order would take is not known, and the query
//! runs as its one graph after all ([`FingerprintQuery::read_back`] gives none). That costs
//! the first graph for nothing, so only a query whose cut is unlikely to fall between tied
//! groups runs so ([`top_counts`]).
//!
//! The second graph costs a few milliseconds whatever the table's size, which a query that
//! reads few rows does not save in its first
//! ([`FINGERPRINT_ROWS`](crate::plan::physical_plan::FINGERPRINT_ROWS)): it runs as its one
//! graph.

use crate::plan::derived_keys::derive_keys;
use crate::plan::late_rows::{fits_row_ids, read_back_graph, LateQuery, LATE_MAX_ROWS};
use crate::plan::logical::{Body, Having, Limit, WcolLogicalPlan};
use crate::plan::physical_plan::{
    few_valued_key, rows_read, ParquetMetadataCatalog, PhysicalPlannerConfig,
};
use crate::plan::query_dispatch::{PlannedQuery, Table};
use crate::plan::result::{i64_column_values, row_frames};
use crate::plan::sql_parser::{break_ties_at_limit, NumberKind, OutputItem, OutputSource};
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{OwnedColumn, OwnedWcolBatch};
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::program::types::{AggExpr, AggKind, GroupValue, KeyOrder, SortKey, SortTarget};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, TailProgram};
use wcol_parquet::Plan;

use crate::plan::execution_graph::ExecutionPlan;

/// A query of a few groups of one text key, as its two graphs read it.
#[derive(Debug, PartialEq)]
pub(crate) struct FingerprintQuery {
    /// The first graph: the query grouped by its key's fingerprint, whose rows hold each
    /// aggregate and then the group's least row id.
    pub pick: PlannedQuery,
    /// The text key, which the second graph reads back.
    text: u32,
    row_id: u32,
    /// Where each of the query's result columns comes from, in order.
    carried: Vec<Carried>,
    /// The query's result columns, as written.
    output: Vec<OutputItem>,
    /// The query's order, ties broken as its one graph breaks them: how many of its keys are
    /// the query's own, then each key, an aggregate or the text.
    own_keys: usize,
    sort: Vec<SortKey>,
    limit: (u64, u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Carried {
    /// The text key, read back by row id.
    Text,
    /// The aggregate at this index, from the pick's rows.
    Aggregate(u32),
    /// A constant key, the same in every group.
    Constant(i64),
}

/// The fingerprint's two key parts lead a pick's row; its aggregates follow, and the row id
/// last (`result_columns`).
const KEY_PARTS: u32 = 2;

/// The most groups a fingerprint query takes, its OFFSET with its LIMIT. Deeper in a ranking
/// the counts are small and tie at the cut, which runs the query twice: ClickBench's Q38 takes
/// ranks 1001 to 1010 of ten thousand groups, and its cut falls between ties.
const MOST_GROUPS: u64 = 100;
// A read-back names each group it takes, and the one past them, by a row id.
const _: () = assert!(MOST_GROUPS < LATE_MAX_ROWS);

/// `logical`'s OFFSET, LIMIT and group key, where it takes a few of one column's most counted
/// groups, as far as the query says without its table: an aggregate of counts with no HAVING,
/// ordered by its aggregates alone, the first of them descending, as the least counted groups
/// tie. The key is its one group key that the scan does not compute: a key the other keys
/// decide is one it computes ([`derive_keys`]), so that one stays.
pub(crate) fn top_counts(logical: &WcolLogicalPlan) -> Option<(u64, u64, u32)> {
    let Some(Limit {
        skip,
        fetch: Some(fetch),
    }) = logical.limit
    else {
        return None;
    };
    let by_counts = |key: &SortKey| matches!(key.target, SortTarget::Aggregate(_));
    let most_first = logical.sort.first().is_some_and(|key| key.order.descending);
    let few = skip.saturating_add(fetch) <= MOST_GROUPS;
    let Body::Aggregate(agg) = &logical.body else {
        return None;
    };
    let counts = (agg.aggregates.iter())
        .all(|aggregate| matches!(aggregate.kind, AggKind::CountStar | AggKind::Count));
    let computed = |key: u32| logical.computed.iter().any(|column| column.id == key);
    let mut read = agg.group_by.iter().filter(|&&key| !computed(key));
    let (Some(&key), None) = (read.next(), read.next()) else {
        return None;
    };
    let ranked = few && most_first && logical.sort.iter().all(by_counts);
    (ranked && counts && agg.having == Having::Every).then_some((skip, fetch, key))
}

/// `planned` over a table of `catalog`'s columns and `metadata` as a fingerprint query, or
/// `None` where it is not one: an aggregate of counts grouped by one text column the table
/// stores, which takes a few of its most counted groups ([`top_counts`]) and reads at least
/// `fewest_rows` rows. A key of few values is not one either: scans group a small
/// dictionary's rows by its ids, which costs less than their fingerprints (MobilePhoneModel
/// of full hits took 338 ms so, from 193).
pub(crate) fn fingerprint_query(
    (logical, output): &PlannedQuery,
    catalog: &[CatalogColumn],
    metadata: &ParquetMetadataCatalog,
    fewest_rows: u64,
) -> WcolResult<Option<FingerprintQuery>> {
    let Some(top) = top_counts(logical) else {
        return Ok(None);
    };
    let text = top.2;
    // What the table's statistics settle comes before the plan is copied and its keys derived,
    // which copies those statistics too: the key's kind, then its rows, a pass over row groups.
    let stored_text = (catalog.get(text as usize)).is_some_and(|c| c.kind == ColumnKind::Text);
    let many_valued = stored_text && !few_valued_key(text, metadata);
    // A table that cannot be read, or ties that cannot be broken, fail the query here as they
    // fail its one graph, which reads the same row groups and breaks the same ties.
    if !many_valued || rows_read(logical, metadata)? < fewest_rows {
        return Ok(None);
    }
    let tied = break_ties_at_limit(logical.clone(), output)
        .map_err(|err| WcolError::from(err).context("sql"))?;
    let row_id = catalog.len() as u32;
    Ok(by_fingerprint(
        tied,
        logical.sort.len(),
        output,
        top,
        row_id,
        metadata,
    ))
}

/// [`fingerprint_query`] of a query whose statistics say it is one: `tied`, its plan with the
/// ties of its `own_keys` sort keys broken, taking `skip` and `fetch` of the groups of `text`.
fn by_fingerprint(
    tied: WcolLogicalPlan,
    own_keys: usize,
    output: &[OutputItem],
    (skip, fetch, text): (u64, u64, u32),
    row_id: u32,
    metadata: &ParquetMetadataCatalog,
) -> Option<FingerprintQuery> {
    let taken = skip + fetch;
    // A constant key leaves the group key, as for the query's one graph.
    let (mut plan, output) = derive_keys(tied, output.to_vec(), metadata);
    let Body::Aggregate(agg) = &mut plan.body else {
        return None;
    };
    if agg.group_by != [text] {
        return None;
    }
    let aggregates = agg.aggregates.len() as u32;
    let sorts_counts = plan.sort.iter().all(|key| match key.target {
        SortTarget::Aggregate(index) => index < aggregates,
        SortTarget::Column(column) => column == text,
    });
    let carried: Option<Vec<Carried>> = (output.iter())
        .map(|item| match item.source {
            OutputSource::Key(0) => Some(Carried::Text),
            OutputSource::Aggregate(index) if index < aggregates => {
                (item.print == Print::Plain).then_some(Carried::Aggregate(index))
            }
            OutputSource::Aggregate(index) => {
                match agg.computed.get((index - aggregates) as usize)? {
                    GroupValue::Constant(value) => Some(Carried::Constant(*value)),
                    _ => None,
                }
            }
            OutputSource::Key(_) | OutputSource::Column(_) => None,
        })
        .collect();
    let carried = carried.filter(|_| sorts_counts)?;

    // The fingerprint's halves are numbered after the row id and what the scan computes already.
    let low = plan.computed.last().map_or(row_id, |column| column.id) + 1;
    let high = low + 1;
    plan.computed.push(Computed {
        id: low,
        expr: ColumnExpr::Fingerprint { text },
    });
    plan.computed.push(Computed {
        id: high,
        expr: ColumnExpr::FingerprintHigh { low },
    });
    agg.group_by = vec![low, high];
    agg.computed.clear();
    agg.aggregates.push(AggExpr {
        kind: AggKind::Min,
        column: Some(row_id),
        offset: 0,
    });
    plan.columns.push(row_id);
    let sort = std::mem::take(&mut plan.sort);
    let by_print = [low, high].map(|part| SortKey {
        target: SortTarget::Column(part),
        order: KeyOrder::ASCENDING,
    });
    plan.sort = (sort[..own_keys].iter().cloned().chain(by_print)).collect();
    // One group past those taken shows whether the cut falls between tied groups.
    plan.limit = Some(Limit {
        skip: 0,
        fetch: Some(taken + 1),
    });
    let picked = (0..=aggregates)
        .map(|index| OutputItem {
            name: format!("__picked{index}"),
            source: OutputSource::Aggregate(index),
            print: Print::Plain,
            number: NumberKind::Integer,
        })
        .collect();
    Some(FingerprintQuery {
        pick: (plan, picked),
        text,
        row_id,
        carried,
        output,
        own_keys,
        sort,
        limit: (skip, fetch),
    })
}

impl FingerprintQuery {
    /// The second graph and its result columns: the text read back for the groups in `picked`,
    /// the first graph's row frames, beside their values, in the query's order. The pick read
    /// `objects` as the job's sources from `start` on, which its row ids name. None where
    /// the cut falls between groups tied on the query's keys.
    pub(crate) fn read_back(
        &self,
        objects: &[(&str, &Plan)],
        start: usize,
        picked: &[u8],
        batch_rows: u32,
        config: &PhysicalPlannerConfig,
    ) -> WcolResult<Option<(ExecutionPlan, Vec<ResultColumn>)>> {
        let aggregates = self.pick.1.len() as u32 - 1;
        let (skip, fetch) = self.limit;
        let taken = (skip + fetch) as usize;
        let mut counts = (0..aggregates)
            .map(|index| i64_column_values(picked, KEY_PARTS + index))
            .collect::<Result<Vec<_>, _>>()?;
        let mut ids = i64_column_values(picked, KEY_PARTS + aggregates)?;
        let tied = |key: &SortKey| match key.target {
            SortTarget::Aggregate(index) => {
                let of = &counts[index as usize];
                of.get(taken).is_some_and(|next| of[taken - 1] == *next)
            }
            SortTarget::Column(_) => false,
        };
        if taken > 0 && self.sort[..self.own_keys].iter().all(tied) {
            return Ok(None);
        }
        ids.truncate(taken);
        counts.iter_mut().for_each(|of| of.truncate(taken));
        // An aggregate's column is numbered after the row id, and a constant's after those,
        // by its place in the result.
        let of_aggregate = |index: u32| self.row_id + 1 + index;
        let column = |at: usize, carried: &Carried| match *carried {
            Carried::Text => self.text,
            Carried::Aggregate(index) => of_aggregate(index),
            Carried::Constant(_) => of_aggregate(aggregates) + at as u32,
        };
        let mut columns = Vec::new();
        let present = || vec![1; ids.len()];
        for (index, of) in (0..).zip(counts) {
            columns.push(OwnedColumn::i64(of_aggregate(index), of, present()));
        }
        for (at, carried) in self.carried.iter().enumerate() {
            if let Carried::Constant(value) = *carried {
                let values = vec![value; ids.len()];
                columns.push(OwnedColumn::i64(column(at, carried), values, present()));
            }
        }
        columns.push(OwnedColumn::i64(self.row_id, ids.clone(), present()));
        let beside = OwnedWcolBatch::of_columns(columns)?;
        let beside = match ids.len() {
            0 => Vec::new(),
            _ => row_frames(beside)?,
        };
        let columns: Vec<ResultColumn> = (self.output.iter().zip(&self.carried).enumerate())
            .map(|(at, (item, carried))| ResultColumn {
                name: item.name.clone(),
                column: column(at, carried),
                print: item.print,
            })
            .collect();
        let sort = (self.sort.iter())
            .map(|key| SortKey {
                target: SortTarget::Column(match key.target {
                    SortTarget::Aggregate(index) => of_aggregate(index),
                    SortTarget::Column(_) => self.text,
                }),
                ..key.clone()
            })
            .collect();
        let then = TailProgram::rows(vec![
            CoordinatorStep::Sort(sort),
            CoordinatorStep::Limit {
                skip,
                fetch: Some(fetch),
            },
            CoordinatorStep::Project(columns.iter().map(|column| column.column).collect()),
        ]);
        let text = LateQuery::of_columns(&self.pick.0.table, vec![self.text], self.row_id);
        let sources = (objects, start);
        let exec = read_back_graph(&text, sources, ids, beside, then, batch_rows, config)?;
        Ok(Some((exec, columns)))
    }
}

/// Whether `table`'s rows have row ids for a pick to keep.
pub(crate) fn has_row_ids(table: &Table<'_>) -> bool {
    fits_row_ids(table.files.objects().iter().map(|(_, footer)| *footer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::physical_plan::{ChunkMeta, LeafStats, ParquetObject};
    use crate::plan::query_dispatch::row_id_catalog_column;
    use crate::plan::sql_parser::{parse_query, plan_query, Column, Numbers};
    use wcol_data::catalog::PhysicalType;
    use wcol_data::error::ErrorClass;
    use wcol_parquet::footer::PageRanges;

    /// `sql` over `ClientIP`, an INT32, and `URL`, as a fingerprint query.
    fn query(sql: &str) -> Option<FingerprintQuery> {
        query_of(sql, None)
    }

    /// As [`query`], where every chunk of `URL` has a dictionary of at most `dictionary` bytes.
    fn query_of(sql: &str, dictionary: Option<u64>) -> Option<FingerprintQuery> {
        query_reading(sql, dictionary, 0)
    }

    /// As [`query_of`], where a fingerprint query reads at least `fewest_rows` rows. The table
    /// has two row groups: 60 rows whose `ClientIP` is 1 to 5, and 40 whose is 10 to 20.
    fn query_reading(
        sql: &str,
        dictionary: Option<u64>,
        fewest_rows: u64,
    ) -> Option<FingerprintQuery> {
        planned_reading(sql, dictionary, fewest_rows, 40).unwrap()
    }

    /// [`query_reading`], or why `sql` cannot be planned over the table, whose footer gives `URL`
    /// `last_rows` rows of its last row group's 40.
    fn planned_reading(
        sql: &str,
        dictionary: Option<u64>,
        fewest_rows: u64,
        last_rows: u64,
    ) -> WcolResult<Option<FingerprintQuery>> {
        let columns = [
            ("ClientIP", ColumnKind::Number, PhysicalType::Int32),
            ("URL", ColumnKind::Text, PhysicalType::ByteArray),
        ];
        let table: Vec<Column> = (columns.iter())
            .map(|&(name, kind, _)| Column {
                name,
                kind,
                numbers: (kind == ColumnKind::Number).then_some(Numbers::Int64),
                print: Print::Plain,
                side: None,
            })
            .collect();
        let catalog: Vec<CatalogColumn> = (columns.iter())
            .map(|&(name, kind, physical)| CatalogColumn {
                name: name.to_string(),
                kind,
                physical,
                ..row_id_catalog_column()
            })
            .collect();
        let chunk = |row_group, rows, column, int_range| ChunkMeta {
            column,
            row_group,
            offset: 4,
            length: 1,
            rows,
            dictionary_in_span: false,
            codec: 0,
            uncompressed: std::num::NonZeroU64::new(1),
            encodings: None,
            page_ranges: PageRanges::Believed,
            dictionary_bytes: None,
            int_range,
        };
        let row_groups = [(0, [60, 60], (1, 5)), (1, [40, last_rows], (10, 20))];
        let chunks = row_groups.iter().flat_map(|&(row_group, rows, ips)| {
            [
                chunk(row_group, rows[0], 0, Some(ips)),
                chunk(row_group, rows[1], 1, None),
            ]
        });
        let hits = ParquetObject::of_chunks("hits.parquet", chunks.collect());
        let metadata = ParquetMetadataCatalog {
            objects: vec![hits],
            leaves: (columns.iter())
                .zip([None, dictionary])
                .map(|(column, dictionary_bytes)| LeafStats {
                    dictionary_bytes,
                    ..LeafStats::of(column.2)
                })
                .collect(),
            ..ParquetMetadataCatalog::default()
        };
        let planned = plan_query(&parse_query(sql).unwrap(), &table).unwrap();
        fingerprint_query(&planned, &catalog, &metadata, fewest_rows)
    }

    /// A table that cannot be read fails the query, as it fails the query's one graph: it is
    /// not taken for a query that is no fingerprint query.
    #[test]
    fn a_table_that_cannot_be_read_fails_the_query() {
        let sql = "SELECT URL, COUNT(*) AS c FROM hits WHERE ClientIP > 0 GROUP BY URL ORDER BY c DESC LIMIT 10";
        let error = planned_reading(sql, None, 0, 39).map(|_| ()).unwrap_err();
        assert_eq!(
            (error.class(), error.as_str()),
            (
                ErrorClass::BadInput,
                "row group 1 in hits.parquet has conflicting row counts"
            )
        );
    }

    /// The pick groups by the two halves the scan computes of the text, after the row id,
    /// keeps each group's least row id, orders tied groups by the halves, and takes one group
    /// past the limit; the text and a constant key are left to the read-back.
    #[test]
    fn a_top_count_of_a_text_key_is_picked_by_its_fingerprint() {
        let found = query("SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10 OFFSET 5");
        let found = found.unwrap();
        let (plan, picked) = &found.pick;
        assert_eq!(plan.columns, vec![1, 2]);
        let exprs: Vec<_> = plan
            .computed
            .iter()
            .map(|c| (c.id, c.expr.clone()))
            .collect();
        let (low, high) = (
            ColumnExpr::Fingerprint { text: 1 },
            ColumnExpr::FingerprintHigh { low: 3 },
        );
        // No scan computes the constant key, so the halves follow the row id, column 2.
        assert_eq!(exprs, vec![(3, low), (4, high)]);
        let agg = plan.aggregate().unwrap();
        assert_eq!(agg.group_by, vec![3, 4]);
        let kinds: Vec<_> = agg.aggregates.iter().map(|a| (a.kind, a.column)).collect();
        assert_eq!(
            kinds,
            vec![(AggKind::CountStar, None), (AggKind::Min, Some(2))]
        );
        assert!(agg.computed.is_empty());
        let targets: Vec<_> = plan
            .sort
            .iter()
            .map(|key| (key.target, key.order.descending))
            .collect();
        let (by, column) = (SortTarget::Aggregate, SortTarget::Column);
        assert_eq!(
            targets,
            vec![(by(0), true), (column(3), false), (column(4), false)]
        );
        assert_eq!(
            plan.limit,
            Some(Limit {
                skip: 0,
                fetch: Some(16)
            })
        );
        let sources: Vec<_> = picked.iter().map(|item| item.source).collect();
        assert_eq!(
            sources,
            vec![OutputSource::Aggregate(0), OutputSource::Aggregate(1)]
        );
        let carried = [Carried::Constant(1), Carried::Text, Carried::Aggregate(0)];
        assert_eq!(found.carried, carried);
        // The root orders the winners as the one graph does: by count, then by text.
        let order: Vec<_> = found.sort.iter().map(|key| key.target).collect();
        assert_eq!((found.own_keys, order), (1, vec![by(0), column(1)]));
        assert_eq!(found.limit, (5, 10));
    }

    /// Anything else runs as its one graph: an order or key the fingerprint does not keep, the
    /// least counted groups, no limit or one deep in the ranking, and aggregates the pick's
    /// rows do not carry.
    #[test]
    fn other_queries_are_not_fingerprint_queries() {
        for sql in [
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY URL LIMIT 10",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC, URL LIMIT 10",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c LIMIT 10",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 101",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10 OFFSET 1000",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL LIMIT 10",
            "SELECT ClientIP, COUNT(*) AS c FROM hits GROUP BY ClientIP ORDER BY c DESC LIMIT 10",
            "SELECT URL, ClientIP, COUNT(*) AS c FROM hits GROUP BY URL, ClientIP ORDER BY c DESC LIMIT 10",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL, ClientIP + 1 ORDER BY c DESC LIMIT 10",
            "SELECT COUNT(*) AS c FROM hits GROUP BY ClientIP + 1 ORDER BY c DESC LIMIT 10",
            "SELECT URL, SUM(ClientIP) AS s FROM hits GROUP BY URL ORDER BY s DESC LIMIT 10",
            "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL HAVING COUNT(*) > 5 ORDER BY c DESC LIMIT 10",
            "SELECT URL FROM hits ORDER BY URL LIMIT 10",
        ] {
            assert_eq!(query(sql), None, "{sql}");
        }
    }

    /// A query that reads few rows runs as its one graph: the rows of the row groups its
    /// filter does not rule out by their bounds, whatever it keeps of them.
    #[test]
    fn a_query_that_reads_few_rows_is_not_grouped_by_fingerprint() {
        let top = "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10";
        assert!(query_reading(top, None, 100).is_some());
        assert_eq!(query_reading(top, None, 101), None);
        let of_one = "SELECT URL, COUNT(*) AS c FROM hits WHERE ClientIP = 12 GROUP BY URL \
                      ORDER BY c DESC LIMIT 10";
        assert!(query_reading(of_one, None, 40).is_some());
        assert_eq!(query_reading(of_one, None, 41), None);
    }

    /// A key of few values, each chunk a small dictionary, is grouped by its ids; one of
    /// large dictionaries by its fingerprint.
    #[test]
    fn a_key_of_few_values_is_not_grouped_by_fingerprint() {
        let top = "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10";
        assert_eq!(query_of(top, Some(829)), None);
        assert!(query_of(top, Some(600 * 1024)).is_some());
    }
}
