use std::sync::Arc;

use anyhow::Result;
use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use kirana_db::execution::context::ExecutionContext;
use parquet::arrow::ArrowWriter;

fn make_ctx() -> ExecutionContext {
    let mut ctx = ExecutionContext::new();
    ctx.register_csv("sample", "data/sample.csv");
    ctx
}

fn make_join_ctx() -> ExecutionContext {
    let mut ctx = ExecutionContext::new();
    ctx.register_csv("sample", "data/sample.csv");
    ctx.register_csv("scores", "data/scores.csv");
    ctx
}

fn run(ctx: &ExecutionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql)
        .expect("SQL failed to plan")
        .collect::<Result<Vec<_>>>()
        .expect("execution failed")
}

#[test]
fn test_select_star_returns_all_rows() {
    let batches = run(&make_ctx(), "SELECT * FROM sample");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);
}

#[test]
fn test_filter_by_id_gt_2() {
    let batches = run(&make_ctx(), "SELECT id, name FROM sample WHERE id > 2");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3);

    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            assert!(ids.value(i) > 2, "expected id > 2, got {}", ids.value(i));
        }
    }
}

#[test]
fn test_filter_by_score_lt_90() {
    // sample.csv scores: Alice 95.5, Bob 87.3, Charlie 91.0, Diana 78.6, Eve 88.9
    // score < 90.0 → Bob, Diana, Eve
    let batches = run(&make_ctx(), "SELECT name FROM sample WHERE score < 90.0");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3);

    let names: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let arr = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows())
                .map(|i| arr.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();

    assert!(names.contains(&"Bob".to_string()));
    assert!(names.contains(&"Diana".to_string()));
    assert!(names.contains(&"Eve".to_string()));
    assert!(!names.contains(&"Alice".to_string()));
    assert!(!names.contains(&"Charlie".to_string()));
}

fn single_batch(ctx: &ExecutionContext, sql: &str) -> RecordBatch {
    run(ctx, sql).into_iter().next().expect("no output batch")
}

#[test]
fn test_count_star() {
    let batch = single_batch(&make_ctx(), "SELECT COUNT(*) FROM sample");
    assert_eq!(batch.num_rows(), 1);
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(col.value(0), 5);
}

#[test]
fn test_sum_float_column() {
    // scores: 95.5 + 87.3 + 91.0 + 78.6 + 88.9 = 441.3
    let batch = single_batch(&make_ctx(), "SELECT SUM(score) FROM sample");
    assert_eq!(batch.num_rows(), 1);
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!((col.value(0) - 441.3).abs() < 1e-6, "got {}", col.value(0));
}

#[test]
fn test_group_by_unique_column() {
    // Every name is distinct → 5 groups
    let batch = single_batch(&make_ctx(), "SELECT name FROM sample GROUP BY name");
    assert_eq!(batch.num_rows(), 5);
}

#[test]
fn test_count_with_filter() {
    // id > 2 keeps 3 rows; COUNT(*) over those = 3
    let batch = single_batch(&make_ctx(), "SELECT COUNT(*) FROM sample WHERE id > 2");
    assert_eq!(batch.num_rows(), 1);
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(col.value(0), 3);
}

#[test]
fn test_order_by_score_asc() {
    // scores: Alice 95.5, Bob 87.3, Charlie 91.0, Diana 78.6, Eve 88.9
    // ascending → Diana, Bob, Eve, Charlie, Alice
    let batches = run(
        &make_ctx(),
        "SELECT name, score FROM sample ORDER BY score ASC",
    );
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);

    let scores: Vec<f64> = batches
        .iter()
        .flat_map(|b| {
            let arr = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            (0..b.num_rows()).map(|i| arr.value(i)).collect::<Vec<_>>()
        })
        .collect();

    for w in scores.windows(2) {
        assert!(w[0] <= w[1], "expected ascending order, got {:?}", scores);
    }
}

#[test]
fn test_order_by_score_desc() {
    // descending → Alice, Charlie, Eve, Bob, Diana
    let batches = run(
        &make_ctx(),
        "SELECT name, score FROM sample ORDER BY score DESC",
    );
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);

    let scores: Vec<f64> = batches
        .iter()
        .flat_map(|b| {
            let arr = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            (0..b.num_rows()).map(|i| arr.value(i)).collect::<Vec<_>>()
        })
        .collect();

    for w in scores.windows(2) {
        assert!(w[0] >= w[1], "expected descending order, got {:?}", scores);
    }
}

#[test]
fn test_order_by_id_desc_first_row_is_5() {
    let batches = run(&make_ctx(), "SELECT id FROM sample ORDER BY id DESC");
    let first_id = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(first_id, 5);
}

#[test]
fn test_inner_join_all_rows_match() {
    // sample has 5 rows with id 1–5; scores has matching id 1–5 → 5 output rows
    let batches = run(
        &make_join_ctx(),
        "SELECT sample.id, sample.name, scores.grade \
         FROM sample JOIN scores ON sample.id = scores.id",
    );
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);
}

#[test]
fn test_inner_join_produces_correct_columns() {
    // Verify the grade column contains expected values for a specific row (id=1 → grade A)
    let batches = run(
        &make_join_ctx(),
        "SELECT sample.id, scores.grade FROM sample JOIN scores ON sample.id = scores.id",
    );
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let arr = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..b.num_rows()).map(|i| arr.value(i)).collect::<Vec<_>>()
        })
        .collect();
    let grades: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let arr = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows())
                .map(|i| arr.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();

    // id=1 should have grade="A", id=2 → "B", id=4 → "C"
    let pos1 = ids.iter().position(|&i| i == 1).unwrap();
    let pos2 = ids.iter().position(|&i| i == 2).unwrap();
    let pos4 = ids.iter().position(|&i| i == 4).unwrap();
    assert_eq!(grades[pos1], "A");
    assert_eq!(grades[pos2], "B");
    assert_eq!(grades[pos4], "C");
}

/// Write the same data as sample.csv into a Parquet file at `path`, then
/// return an ExecutionContext with it registered as "sample_pq".
fn make_parquet_ctx(path: &str) -> ExecutionContext {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("age", DataType::Int64, false),
        Field::new("score", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec![
                "Alice", "Bob", "Charlie", "Diana", "Eve",
            ])),
            Arc::new(Int64Array::from(vec![30, 25, 35, 28, 32])),
            Arc::new(Float64Array::from(vec![95.5, 87.3, 91.0, 78.6, 88.9])),
        ],
    )
    .expect("failed to build parquet test batch");

    let file = std::fs::File::create(path).expect("failed to create parquet test file");
    let mut writer = ArrowWriter::try_new(file, schema, None).expect("failed to create writer");
    writer.write(&batch).expect("write failed");
    writer.close().expect("close failed");

    let mut ctx = ExecutionContext::new();
    ctx.register_parquet("sample_pq", path);
    ctx
}

#[test]
fn test_parquet_select_star_returns_all_rows() {
    let path = "/tmp/kirana_test_sample.parquet";
    let ctx = make_parquet_ctx(path);
    let batches = run(&ctx, "SELECT * FROM sample_pq");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);
}

#[test]
fn test_parquet_filter_returns_correct_rows() {
    let path = "/tmp/kirana_test_filter.parquet";
    let ctx = make_parquet_ctx(path);
    // score < 90.0 → Bob (87.3), Diana (78.6), Eve (88.9)
    let batches = run(&ctx, "SELECT name FROM sample_pq WHERE score < 90.0");
    let names: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let arr = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows())
                .map(|i| arr.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(names.len(), 3);
    assert!(names.contains(&"Bob".to_string()));
    assert!(names.contains(&"Diana".to_string()));
    assert!(names.contains(&"Eve".to_string()));
}

#[test]
fn test_parquet_matches_csv_results() {
    // Run the same aggregate query on CSV and Parquet; results must match.
    let path = "/tmp/kirana_test_agg.parquet";
    let pq_ctx = make_parquet_ctx(path);
    let csv_ctx = make_ctx();

    let pq_batch = single_batch(&pq_ctx, "SELECT COUNT(*) FROM sample_pq");
    let csv_batch = single_batch(&csv_ctx, "SELECT COUNT(*) FROM sample");

    let pq_count = pq_batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let csv_count = csv_batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(pq_count, csv_count);
    assert_eq!(pq_count, 5);
}
