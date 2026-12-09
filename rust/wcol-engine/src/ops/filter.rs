//! Filter: row WCOL → same batch + [`SelectionMask`](crate::stream::SelectionMask) (no column
//! compaction).

use crate::exec::operator::{Operator, OperatorIo, StreamProgress, WcolStreamItem};
use crate::ir::CatalogColumn;
use crate::ops::query::batch::BatchFilter;
use crate::program::types::Predicate;

pub struct FilterOp {
    filter: BatchFilter,
}

impl FilterOp {
    pub fn from_predicates(
        predicates: &[Predicate],
        catalog: &[CatalogColumn],
    ) -> Result<Self, String> {
        let filter = BatchFilter::from_predicates(predicates, catalog)?
            .ok_or_else(|| "filter is not supported by the batch kernel".to_string())?;
        Ok(Self { filter })
    }

    pub fn is_empty(&self) -> bool {
        self.filter.is_empty()
    }

    /// Set `item`'s mask to the rows that pass, owned or lent alike.
    pub fn apply(&mut self, item: &mut WcolStreamItem<'_>) -> Result<(), String> {
        let mut col_view = Vec::new();
        let mask = self.filter.selection(&item.view(&mut col_view))?;
        item.set_selection(mask);
        Ok(())
    }
}

impl Operator for FilterOp {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn poll(&mut self, io: &mut OperatorIo<'_, '_, '_>) -> Result<StreamProgress, String> {
        if !io.output_slot_free() {
            return Ok(StreamProgress::Blocked);
        }
        if let Some(slot) = io.input_slot.as_mut() {
            if let Some(mut item) = slot.take() {
                self.apply(&mut item)?;
                *io.output = Some(item);
                return Ok(StreamProgress::HaveOutput);
            }
        } else if io.input_item().is_some() {
            return Err(
                "filter requires OperatorIo::input_slot (zero-copy batch move)".to_string(),
            );
        }

        if io.input_eof {
            return Ok(StreamProgress::Finished);
        }
        Ok(StreamProgress::NeedInput)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::ColumnKind;
    use crate::program::types::{CmpOp, Compare, Literal};
    use crate::stream::{OwnedWcolBatch, WcolColumn};

    fn filtered(filter: &mut FilterOp, batch: OwnedWcolBatch) -> OwnedWcolBatch {
        let mut item = WcolStreamItem::from_row_batch(batch);
        filter.apply(&mut item).unwrap();
        item.into_owned().unwrap()
    }

    fn catalog() -> Vec<CatalogColumn> {
        vec![CatalogColumn {
            name: "a".into(),
            kind: ColumnKind::Number,
            physical: 0,
            type_length: 0,
            max_def: 0,
            max_rep: 0,
        }]
    }

    #[test]
    fn filter_attaches_mask_without_shrinking_columns() {
        let mut filter = FilterOp::from_predicates(
            &[Predicate::Compare(Compare {
                column: 0,
                op: CmpOp::Gt,
                value: Literal::Int(5),
            })],
            &catalog(),
        )
        .unwrap();
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![3, 7, 9], vec![1, 1, 1]);
        batch.set_row_count(3).unwrap();
        let batch = filtered(&mut filter, batch);
        assert_eq!(batch.row_count(), 3);
        assert_eq!(batch.effective_selection_mask().selected_count(), 2);
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        assert!(matches!(view.columns[0], WcolColumn::I64 { values, .. } if values.len() == 3));
    }

    #[test]
    fn bigint_literals_above_2_pow_53_stay_distinct() {
        let mut filter = FilterOp::from_predicates(
            &[Predicate::Compare(Compare {
                column: 0,
                op: CmpOp::Eq,
                value: Literal::Int(9_007_199_254_740_993),
            })],
            &catalog(),
        )
        .unwrap();
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(
            0,
            vec![9_007_199_254_740_992, 9_007_199_254_740_993],
            vec![1, 1],
        );
        batch.set_row_count(2).unwrap();
        let batch = filtered(&mut filter, batch);
        assert!(batch.effective_selection_mask().is_selected(1));
        assert!(!batch.effective_selection_mask().is_selected(0));
    }

    #[test]
    fn like_on_a_numeric_column_fails_when_the_filter_opens() {
        let opened = FilterOp::from_predicates(
            &[Predicate::Like {
                column: 0,
                pattern: "%x".into(),
                negated: false,
            }],
            &catalog(),
        );
        match opened {
            Err(err) => assert!(err.contains("LIKE"), "{err}"),
            Ok(_) => panic!("LIKE on a numeric column was accepted"),
        }
    }
}
