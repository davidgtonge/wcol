//! `accelerated` as a program uses it, over a table on each side of the size that WCOL is given.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionContext;
use datafusion_physical_plan::displayable;
use wcol_datafusion::accelerated;

#[tokio::test(flavor = "multi_thread")]
async fn only_a_large_table_is_wcols() {
    let sql = "SELECT n, COUNT(*) AS c FROM t GROUP BY n ORDER BY n LIMIT 3";
    let batch = Int32Array::from_iter_values((0..100_000).map(|row| row % 50));
    let batch = RecordBatch::try_from_iter([("n", Arc::new(batch) as ArrayRef)]).unwrap();
    for (batches, is_wcols) in [(29, false), (30, true)] {
        let name = format!("wcol-size-{batches}-{}.parquet", std::process::id());
        let path = std::env::temp_dir().join(name);
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        for _ in 0..batches {
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        let context = accelerated(SessionContext::new());
        let name = path.to_str().unwrap();
        let options = Default::default();
        context.register_parquet("t", name, options).await.unwrap();

        let plan = context.sql(sql).await.unwrap();
        let plan = plan.create_physical_plan().await.unwrap();
        let plan = displayable(plan.as_ref()).indent(false).to_string();
        let shown = context.sql(&format!("EXPLAIN VERBOSE {sql}")).await;
        let shown = shown.unwrap().to_string().await.unwrap();
        let rows = context.sql(sql).await.unwrap().collect().await.unwrap();
        std::fs::remove_file(&path).unwrap();

        assert_eq!(plan.contains("WcolExec"), is_wcols, "{plan}");
        let why = format!("a table of {} rows", batches * 100_000);
        assert_eq!(shown.contains(&why), !is_wcols, "{shown}");
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }
}
