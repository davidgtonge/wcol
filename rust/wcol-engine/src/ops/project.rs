//! Project: keep `SELECT` columns in list order. Rows stay dense; the selection mask is copied.

use crate::exec::operator::{Operator, OperatorIo, StreamProgress, WcolStreamItem};
use crate::stream::{OwnedWcolBatch, SelectionMask, WcolBatch, WcolColumn};

pub struct ProjectOp {
    output_ids: Vec<u32>,
}

impl ProjectOp {
    pub fn from_columns(output_ids: Vec<u32>) -> Result<Self, String> {
        if output_ids.is_empty() {
            return Err("project has no output columns".to_string());
        }
        Ok(Self { output_ids })
    }

    pub fn output_ids(&self) -> &[u32] {
        &self.output_ids
    }

    /// `view` with only the output columns, in their order: no copy.
    pub fn select<'v>(
        &self,
        view: &WcolBatch<'v>,
        columns: &'v mut Vec<WcolColumn<'v>>,
    ) -> Result<WcolBatch<'v>, String> {
        for id in &self.output_ids {
            let column = view
                .columns
                .iter()
                .find(|col| column_id(col) == *id)
                .ok_or_else(|| format!("project column {id} was not decoded"))?;
            columns.push(*column);
        }
        Ok(WcolBatch { columns, ..*view })
    }

    /// Copy the output columns of `view`, every row, and `selection` with them. It is the one
    /// copy of a lent batch's rows: the partitioned sink reads its rows by their place in the
    /// input.
    pub fn project(
        &self,
        view: &WcolBatch<'_>,
        selection: Option<&SelectionMask>,
    ) -> Result<OwnedWcolBatch, String> {
        let mut columns = Vec::with_capacity(self.output_ids.len());
        let mut out = OwnedWcolBatch::from_view(&self.select(view, &mut columns)?, None)?;
        if let Some(mask) = selection {
            out.set_selection_mask(mask.clone());
        }
        Ok(out)
    }

    fn project_item(&self, item: &WcolStreamItem<'_>) -> Result<OwnedWcolBatch, String> {
        let mut col_view = Vec::new();
        self.project(&item.view(&mut col_view), item.selection())
    }
}

fn column_id(col: &WcolColumn<'_>) -> u32 {
    match col {
        WcolColumn::I64 { column, .. }
        | WcolColumn::F64 { column, .. }
        | WcolColumn::DictId { column, .. }
        | WcolColumn::Utf8 { column, .. } => *column,
    }
}

impl Operator for ProjectOp {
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
            if let Some(item) = slot.take() {
                *io.output = Some(WcolStreamItem::from_row_batch(self.project_item(&item)?));
                return Ok(StreamProgress::HaveOutput);
            }
        } else if let Some(item) = io.input {
            *io.output = Some(WcolStreamItem::from_row_batch(self.project_item(item)?));
            return Ok(StreamProgress::HaveOutput);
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

    #[test]
    fn project_drops_unlisted_columns_and_keeps_the_mask() {
        let project = ProjectOp::from_columns(vec![1, 2, 3]).unwrap();
        assert_eq!(project.output_ids(), &[1, 2, 3]);
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![0, 2, 0, 5], vec![1, 1, 1, 1]);
        batch.push_i64_column(1, vec![10, 20, 30, 40], vec![1, 1, 1, 1]);
        batch.push_i64_column(2, vec![11, 21, 31, 41], vec![1, 1, 1, 1]);
        batch.push_i64_column(3, vec![1, 2, 3, 4], vec![1, 1, 1, 1]);
        batch.set_row_count(4).unwrap();
        let mut mask = SelectionMask::with_rows(4);
        mask.set_selected(1, true);
        mask.set_selected(3, true);
        let mut view = Vec::new();
        let out = project
            .project(&batch.view_with(&mut view), Some(&mask))
            .unwrap();
        assert_eq!(out.row_count(), 4);
        assert_eq!(out.effective_selection_mask().selected_count(), 2);
        let mut columns = Vec::new();
        let mut cols: Vec<_> = (out.view_with(&mut columns).columns.iter())
            .map(|col| match col {
                WcolColumn::I64 { column, values, .. } => (*column, values.to_vec()),
                _ => panic!("an i64 column"),
            })
            .collect();
        cols.sort_by_key(|(id, _)| *id);
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].0, 1);
        assert_eq!(cols[0].1, vec![10, 20, 30, 40]);
        assert_eq!(cols[2].0, 3);
    }
}
