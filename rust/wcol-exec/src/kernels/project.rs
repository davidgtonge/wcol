//! Project: keep `SELECT` columns in list order. Every row stays.

use wcol_data::error::WcolResult;
use wcol_data::{OwnedWcolBatch, WcolBatch, WcolColumn};

pub(crate) struct ProjectOp {
    output_ids: Vec<u32>,
}

impl ProjectOp {
    pub(crate) fn from_columns(output_ids: Vec<u32>) -> WcolResult<Self> {
        if output_ids.is_empty() {
            return Err("project has no output columns".into());
        }
        Ok(Self { output_ids })
    }

    /// `view` with only the output columns, in their order: no copy.
    pub(crate) fn select<'a, 'v>(
        &self,
        view: &WcolBatch<'a>,
        columns: &'v mut Vec<WcolColumn<'a>>,
    ) -> WcolResult<WcolBatch<'v>> {
        columns.reserve_exact(self.output_ids.len());
        for id in &self.output_ids {
            let column = view
                .columns
                .iter()
                .find(|col| col.column() == *id)
                .ok_or_else(|| format!("project column {id} was not decoded"))?;
            columns.push(*column);
        }
        WcolBatch::new(view.row_count, view.dict_scope, columns)
    }

    /// Copy the output columns of `view`, every row: the partitioned sink reads its rows by
    /// their place in the input.
    pub(crate) fn project(&self, view: &WcolBatch<'_>) -> WcolResult<OwnedWcolBatch> {
        let mut columns = Vec::with_capacity(self.output_ids.len());
        OwnedWcolBatch::from_view(&self.select(view, &mut columns)?, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::OwnedColumn;

    #[test]
    fn project_drops_unlisted_columns() {
        let project = ProjectOp::from_columns(vec![1, 2, 3]).unwrap();
        let batch = OwnedWcolBatch::of_columns(vec![
            OwnedColumn::i64(0, vec![0, 2, 0, 5], vec![1, 1, 1, 1]),
            OwnedColumn::i64(1, vec![10, 20, 30, 40], vec![1, 1, 1, 1]),
            OwnedColumn::i64(2, vec![11, 21, 31, 41], vec![1, 1, 1, 1]),
            OwnedColumn::i64(3, vec![1, 2, 3, 4], vec![1, 1, 1, 1]),
        ])
        .unwrap();
        let mut view = Vec::new();
        let out = project.project(&batch.view_with(&mut view)).unwrap();
        assert_eq!(out.row_count(), 4);
        let mut columns = Vec::new();
        let mut cols: Vec<_> = (out.view_with(&mut columns).columns.iter())
            .map(|col| match col {
                WcolColumn::I64 { column, values, .. } => {
                    (*column, values.iter().collect::<Vec<_>>())
                }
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
