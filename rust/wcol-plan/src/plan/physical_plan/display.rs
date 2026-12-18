//! Text form of a physical plan, its operators, predicates and aggregates, which the planner's
//! tests compare.

use super::*;
use wcol_exec::program::types::GroupValue;

pub(super) fn fmt_sort_target(target: SortTarget) -> String {
    match target {
        SortTarget::Column(column) => column.to_string(),
        SortTarget::Aggregate(index) => format!("agg:{index}"),
    }
}

pub(super) fn fmt_predicate(pred: &Predicate) -> String {
    match pred {
        Predicate::Compare { column, op, value } => {
            format!("{column} {} {}", fmt_cmp(*op), fmt_literal(value))
        }
        Predicate::Like {
            column,
            pattern,
            negated,
        } => format!(
            "{column} {}like text:{pattern:?}",
            if *negated { "not " } else { "" }
        ),
        Predicate::In {
            column,
            values,
            negated,
        } => {
            let body = values
                .iter()
                .map(fmt_literal)
                .collect::<Vec<_>>()
                .join(", ");
            format!("{column} {}in [{body}]", if *negated { "not " } else { "" })
        }
    }
}

pub(super) fn fmt_cmp(op: CmpOp) -> &'static str {
    match op {
        CmpOp::Eq => "eq",
        CmpOp::NotEq => "ne",
        CmpOp::Lt => "lt",
        CmpOp::LtEq => "le",
        CmpOp::Gt => "gt",
        CmpOp::GtEq => "ge",
    }
}

pub(super) fn fmt_literal(lit: &Literal) -> String {
    match lit {
        Literal::Int(value) => format!("i64:{value}"),
        Literal::Float(bits) => format!("f64:{bits:#x}"),
        Literal::Text(value) => format!("text:{value:?}"),
    }
}

pub(super) fn fmt_agg(agg: &AggExpr) -> String {
    let text = fmt_agg_body(agg);
    match (agg.offset, text.strip_suffix(')')) {
        (0, _) | (_, None) => text,
        (offset, Some(open)) => format!("{open} {offset:+})"),
    }
}

pub(super) fn fmt_agg_body(agg: &AggExpr) -> String {
    match agg.kind {
        AggKind::CountStar => "count(*)".into(),
        AggKind::Count => format!("count({})", agg.column.unwrap_or(0)),
        AggKind::Sum => format!("sum({})", agg.column.unwrap_or(0)),
        AggKind::Min => format!("min({})", agg.column.unwrap_or(0)),
        AggKind::Max => format!("max({})", agg.column.unwrap_or(0)),
        AggKind::Avg => format!("avg({})", agg.column.unwrap_or(0)),
        AggKind::CountDistinct => format!("count(distinct {})", agg.column.unwrap_or(0)),
        AggKind::ApproxDistinct => format!("approx_distinct({})", agg.column.unwrap_or(0)),
    }
}

pub(super) fn fmt_kind(kind: &OpKind) -> String {
    match kind {
        OpKind::R2Fetch { fetch_ids } => format!("r2_fetch {fetch_ids:?}"),
        OpKind::Decode { groups } => {
            let body = groups
                .iter()
                .map(|group| {
                    format!(
                        "{} rg={} rows={} columns={:?} reads={:?}",
                        group.object_id, group.row_group, group.rows, group.columns, group.reads
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            format!("decode [{body}]")
        }
        OpKind::Filter { predicates } => {
            let body = predicates
                .iter()
                .map(fmt_predicate)
                .collect::<Vec<_>>()
                .join(" and ");
            format!("filter {body}")
        }
        OpKind::Project { columns } => format!("project {columns:?}"),
        OpKind::PartialAggregate {
            group_by,
            aggregates,
        } => {
            format!(
                "partial_aggregate group={group_by:?} {}",
                fmt_aggs(aggregates)
            )
        }
        OpKind::FinalAggregate {
            group_by,
            aggregates,
            computed,
            having,
        } => {
            let computed: String = computed
                .iter()
                .map(|c| match c {
                    GroupValue::AddMultiple(c) => {
                        format!(" agg{}+{}*agg{}", c.base, c.factor, c.times)
                    }
                    GroupValue::KeyPlus { key, delta } => format!(" key{key}+{delta}"),
                    GroupValue::Constant(value) => format!(" {value}"),
                })
                .collect();
            let having = having.map_or(String::new(), |bound| {
                format!(
                    " having agg{} in {}..={}",
                    bound.aggregate, bound.min, bound.max
                )
            });
            format!(
                "final_aggregate group={group_by:?} {}{computed}{having}",
                fmt_aggs(aggregates)
            )
        }
        OpKind::Exchange => "exchange".into(),
        OpKind::HashExchange { keys, partitions } => {
            format!("hash_exchange keys={keys:?} partitions={partitions}")
        }
        OpKind::RangeExchange {
            keys,
            partitions,
            splits: _,
        } => format!("range_exchange keys={keys:?} partitions={partitions}"),
        OpKind::Sort { keys } => {
            let body = keys
                .iter()
                .map(|key| {
                    format!(
                        "{} {} {}",
                        fmt_sort_target(key.target),
                        if key.descending { "desc" } else { "asc" },
                        if key.nulls_first {
                            "nulls_first"
                        } else {
                            "nulls_last"
                        }
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("sort {body}")
        }
        OpKind::Limit { skip, fetch } => format!(
            "limit skip={skip} fetch={}",
            fetch
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".into())
        ),
        OpKind::Sink {
            kind: SinkKind::Rows,
        } => "sink rows".into(),
        OpKind::Sink {
            kind:
                SinkKind::Parquet {
                    target_row_group_rows,
                    partition_columns,
                },
        } => format!(
            "sink parquet row_group_rows={target_row_group_rows} partition={partition_columns:?}"
        ),
        OpKind::MetadataAggregate { values, .. } => {
            format!("metadata_aggregate values={values:?}")
        }
        OpKind::TopK { keys, n } => {
            let body = keys
                .iter()
                .map(|key| {
                    format!(
                        "{} {} {}",
                        fmt_sort_target(key.target),
                        if key.descending { "desc" } else { "asc" },
                        if key.nulls_first {
                            "nulls_first"
                        } else {
                            "nulls_last"
                        }
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("topk n={n} {body}")
        }
    }
}

pub(super) fn fmt_aggs(aggregates: &[AggExpr]) -> String {
    aggregates
        .iter()
        .map(fmt_agg)
        .collect::<Vec<_>>()
        .join(", ")
}

impl WcolPhysicalPlan {
    pub(super) fn canonical_text(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("root {}\n", self.root));
        for fetch in &self.fetches {
            out.push_str(&format!(
                "fetch {} node={} object={:?} offset={} length={} reads={:?}\n",
                fetch.id,
                fetch.node.0,
                fetch.object_id,
                fetch.offset,
                fetch.length,
                fetch.logical_reads
            ));
        }
        for read in &self.logical_reads {
            let pieces = read
                .pieces
                .iter()
                .map(|piece| format!("f{}@{}+{}", piece.fetch_id, piece.read_offset, piece.length))
                .collect::<Vec<_>>()
                .join(",");
            out.push_str(&format!(
                "read {} scan={} node={} object={:?} row_group={} column={} offset={} length={} dictionary={} codec={} fetch={} pieces=[{pieces}]\n",
                read.id,
                read.scan,
                read.node.0,
                read.object_id,
                read.row_group,
                read.column,
                read.offset,
                read.length,
                u8::from(read.dictionary),
                read.codec,
                read.fetch_id
            ));
        }
        for op in &self.operators {
            let node = op
                .node
                .map(|id| id.0.to_string())
                .unwrap_or_else(|| "coordinator".into());
            out.push_str(&format!(
                "op {} node={node} {} inputs={:?}\n",
                op.id,
                fmt_kind(&op.kind),
                op.inputs
            ));
        }
        for node in &self.metrics.nodes {
            out.push_str(&format!(
                "metric node={} logical={} fetched={} requests={}\n",
                node.node.0, node.logical_bytes, node.fetched_bytes, node.request_count
            ));
        }
        out.push_str(&format!(
            "metric requests={} logical={} fetched={} over_read={} over_read_ppm={}\n",
            self.metrics.request_count,
            self.metrics.logical_bytes,
            self.metrics.fetched_bytes,
            self.metrics.over_read_bytes,
            self.metrics.over_read_ppm
        ));
        out
    }
}
