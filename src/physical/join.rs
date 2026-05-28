use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::logical::expr::{BinaryOp, Expr, JoinType};
use crate::physical::plan::{BoxedIter, PhysicalPlan};

pub struct HashJoinExec {
    join_type: JoinType,
    left: Box<dyn PhysicalPlan>,
    right: Box<dyn PhysicalPlan>,
    on: Expr,
}

impl HashJoinExec {
    pub fn new(
        join_type: JoinType,
        left: Box<dyn PhysicalPlan>,
        right: Box<dyn PhysicalPlan>,
        on: Expr,
    ) -> Self {
        Self {
            join_type,
            left,
            right,
            on,
        }
    }
}

impl PhysicalPlan for HashJoinExec {
    fn execute(&self) -> BoxedIter {
        let join_type = self.join_type.clone();
        let left_iter = self.left.execute();
        let right_iter = self.right.execute();
        let on = self.on.clone();
        Box::new(std::iter::once(run_join(
            join_type, left_iter, right_iter, on,
        )))
    }
}

// ── Join key (must be Eq + Hash + Clone) ─────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum JoinKey {
    Int64(i64),
    Utf8(String),
}

fn extract_key(array: &dyn arrow::array::Array, row: usize) -> Result<Option<JoinKey>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Int64 => Ok(Some(JoinKey::Int64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row),
        ))),
        DataType::Utf8 => Ok(Some(JoinKey::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ))),
        other => Err(anyhow!(
            "JOIN key column type '{other}' is not supported; use Int64 or Utf8"
        )),
    }
}

// ── Extract left/right column names from the ON equi-condition ───────────────

fn extract_equi_columns(on: &Expr) -> Result<(String, String)> {
    match on {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (Expr::Column(l), Expr::Column(r)) => Ok((l.clone(), r.clone())),
            _ => Err(anyhow!("JOIN ON must be column = column")),
        },
        _ => Err(anyhow!("JOIN ON must be an equality expression")),
    }
}

// ── Core join logic ───────────────────────────────────────────────────────────

fn column_index(schema: &Schema, name: &str) -> Result<usize> {
    schema
        .index_of(name)
        .map_err(|_| anyhow!("column '{name}' not found in join input"))
}

fn run_join(
    join_type: JoinType,
    left_iter: BoxedIter,
    right_iter: BoxedIter,
    on: Expr,
) -> Result<RecordBatch> {
    let (left_key_col, right_key_col) = extract_equi_columns(&on)?;

    let left_batches: Vec<RecordBatch> = left_iter.collect::<Result<_>>()?;
    let right_batches: Vec<RecordBatch> = right_iter.collect::<Result<_>>()?;

    if left_batches.is_empty() || right_batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    }

    let left_schema = left_batches[0].schema();
    let right_schema = right_batches[0].schema();
    let left_key_idx = column_index(&left_schema, &left_key_col)?;
    let right_key_idx = column_index(&right_schema, &right_key_col)?;

    // Build phase: left key → list of (batch_idx, row_idx)
    let mut hash_table: HashMap<JoinKey, Vec<(usize, usize)>> = HashMap::new();
    for (bi, batch) in left_batches.iter().enumerate() {
        let key_col = batch.column(left_key_idx);
        for ri in 0..batch.num_rows() {
            if let Some(k) = extract_key(key_col.as_ref(), ri)? {
                hash_table.entry(k).or_default().push((bi, ri));
            }
        }
    }

    // Probe phase: collect matched (left_bi, left_ri, right_bi, right_ri)
    // sentinel usize::MAX means "this side is NULL" (used for outer joins)
    const NULL: usize = usize::MAX;
    let mut left_rows: Vec<(usize, usize)> = Vec::new();
    let mut right_rows: Vec<(usize, usize)> = Vec::new();
    // track which left rows were matched (for LEFT join unmatched emission)
    let mut left_matched: Vec<Vec<bool>> = left_batches
        .iter()
        .map(|b| vec![false; b.num_rows()])
        .collect();

    for (rbi, r_batch) in right_batches.iter().enumerate() {
        let key_col = r_batch.column(right_key_idx);
        let mut right_matched = vec![false; r_batch.num_rows()];

        for (rri, matched) in right_matched.iter_mut().enumerate() {
            if let Some(k) = extract_key(key_col.as_ref(), rri)?
                && let Some(hit) = hash_table.get(&k)
            {
                for &(lbi, lri) in hit {
                    left_rows.push((lbi, lri));
                    right_rows.push((rbi, rri));
                    left_matched[lbi][lri] = true;
                    *matched = true;
                }
            }
            if !*matched && matches!(join_type, JoinType::Right) {
                left_rows.push((NULL, NULL));
                right_rows.push((rbi, rri));
            }
        }
    }

    // LEFT JOIN: emit unmatched left rows with NULL on the right
    if matches!(join_type, JoinType::Left) {
        for (lbi, matched_rows) in left_matched.iter().enumerate() {
            for (lri, matched) in matched_rows.iter().enumerate() {
                if !matched {
                    left_rows.push((lbi, lri));
                    right_rows.push((NULL, NULL));
                }
            }
        }
    }

    build_output(&left_batches, &right_batches, &left_rows, &right_rows)
}

fn build_output(
    left_batches: &[RecordBatch],
    right_batches: &[RecordBatch],
    left_rows: &[(usize, usize)],
    right_rows: &[(usize, usize)],
) -> Result<RecordBatch> {
    let left_schema = left_batches[0].schema();
    let right_schema = right_batches[0].schema();

    let num_rows = left_rows.len();
    if num_rows == 0 {
        let fields: Vec<Field> = left_schema
            .fields()
            .iter()
            .chain(right_schema.fields().iter())
            .map(|f| f.as_ref().clone())
            .collect();
        return Ok(RecordBatch::new_empty(Arc::new(Schema::new(fields))));
    }

    let mut fields: Vec<Field> = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();

    for col_i in 0..left_schema.fields().len() {
        let field = left_schema.field(col_i);
        fields.push(Field::new(field.name(), field.data_type().clone(), true));
        columns.push(gather(left_batches, col_i, left_rows, field.data_type())?);
    }
    for col_i in 0..right_schema.fields().len() {
        let field = right_schema.field(col_i);
        fields.push(Field::new(field.name(), field.data_type().clone(), true));
        columns.push(gather(right_batches, col_i, right_rows, field.data_type())?);
    }

    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, columns)?)
}

const NULL: usize = usize::MAX;

fn gather(
    batches: &[RecordBatch],
    col_i: usize,
    indices: &[(usize, usize)],
    dtype: &DataType,
) -> Result<ArrayRef> {
    match dtype {
        DataType::Int64 => {
            let vals: Vec<Option<i64>> = indices
                .iter()
                .map(|&(bi, ri)| {
                    if bi == NULL {
                        return None;
                    }
                    let arr = batches[bi]
                        .column(col_i)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    if arr.is_null(ri) {
                        None
                    } else {
                        Some(arr.value(ri))
                    }
                })
                .collect();
            Ok(Arc::new(Int64Array::from(vals)))
        }
        DataType::Float64 => {
            let vals: Vec<Option<f64>> = indices
                .iter()
                .map(|&(bi, ri)| {
                    if bi == NULL {
                        return None;
                    }
                    let arr = batches[bi]
                        .column(col_i)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();
                    if arr.is_null(ri) {
                        None
                    } else {
                        Some(arr.value(ri))
                    }
                })
                .collect();
            Ok(Arc::new(Float64Array::from(vals)))
        }
        DataType::Utf8 => {
            let vals: Vec<Option<String>> = indices
                .iter()
                .map(|&(bi, ri)| {
                    if bi == NULL {
                        return None;
                    }
                    let arr = batches[bi]
                        .column(col_i)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    if arr.is_null(ri) {
                        None
                    } else {
                        Some(arr.value(ri).to_string())
                    }
                })
                .collect();
            let strs: Vec<Option<&str>> = vals.iter().map(|o| o.as_deref()).collect();
            Ok(Arc::new(StringArray::from(strs)))
        }
        other => Err(anyhow!("unsupported column type in join output: {other}")),
    }
}
