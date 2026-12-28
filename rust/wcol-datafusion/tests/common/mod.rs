//! What the tests of tables and those of the accelerator both use.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use datafusion::prelude::SessionContext;

/// 1,000 rows of each type, every seventh value of a column NULL.
pub fn rows() -> RecordBatch {
    let every = |step: i64| (0..1_000).map(move |row| (row % 7 != step).then_some(row));
    let texts = ["it's", "a%b", "", "né", "A", "a", "\"q\""];
    let text = every(1).map(|row| row.map(|row| texts[row as usize % texts.len()]));
    let int: Int32Array = every(2)
        .map(|row| row.map(|row| row as i32 % 50 - 25))
        .collect();
    let wide: Int32Array = every(4)
        .map(|row| row.map(|row| [i32::MIN, i32::MAX, 0][row as usize % 3]))
        .collect();
    let long: Int64Array = every(3).map(|row| row.map(|row| row << 40)).collect();
    let day: Date32Array = every(4)
        .map(|row| row.map(|row| row as i32 * 40 - 9_000))
        .collect();
    let real: Float64Array = every(5)
        .map(|row| row.map(|row| row as f64 / 8.0))
        .collect();
    // Some 40 hours apart, from 1836.
    let at: TimestampMicrosecondArray = every(6)
        .map(|row| row.map(|row| (row - 500) * 144_123_456_789 * 59))
        .collect();
    RecordBatch::try_from_iter_with_nullable([
        ("n", Arc::new(int) as ArrayRef, true),
        ("wide", Arc::new(wide), true),
        ("Long", Arc::new(long), true),
        ("s", Arc::new(text.collect::<StringArray>()), true),
        ("day", Arc::new(day), true),
        ("x", Arc::new(real), true),
        ("at", Arc::new(at), true),
    ])
    .unwrap()
}

/// `sql`'s rows as text, sorted.
pub async fn answer(context: &SessionContext, sql: &str) -> Vec<String> {
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let row = batch.columns().iter().map(|column| {
                let one = column.slice(row, 1);
                datafusion_common::ScalarValue::try_from_array(&one, 0)
                    .unwrap()
                    .to_string()
            });
            rows.push(row.collect::<Vec<_>>().join("|"));
        }
    }
    rows.sort();
    rows
}
