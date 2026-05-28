use std::sync::Arc;

use anyhow::{Result, anyhow};
use arrow::array::{ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::compute::kernels::{boolean, cmp, numeric};
use arrow::record_batch::RecordBatch;

use crate::logical::expr::{BinaryOp, Expr, ScalarValue};

/// Evaluates a logical [`Expr`] against a [`RecordBatch`] and returns the
/// resulting column as an [`ArrayRef`].
///
/// - `Column` → looks up the named column in the batch.
/// - `Literal` → broadcasts the scalar to a constant-length array.
/// - `BinaryExpr` → evaluates both sides and applies the operator element-wise.
pub fn evaluate(expr: &Expr, batch: &RecordBatch) -> Result<ArrayRef> {
    match expr {
        Expr::Column(name) => {
            let idx = batch
                .schema()
                .index_of(name)
                .map_err(|_| anyhow!("column '{name}' not found in batch"))?;
            Ok(Arc::clone(batch.column(idx)))
        }
        Expr::Literal(scalar) => Ok(scalar_to_array(scalar, batch.num_rows())),
        Expr::BinaryExpr { left, op, right } => {
            let l = evaluate(left, batch)?;
            let r = evaluate(right, batch)?;
            apply_op(&l, op, &r)
        }
    }
}

// Broadcasts a scalar constant into an Arrow array of length `len`.
fn scalar_to_array(scalar: &ScalarValue, len: usize) -> ArrayRef {
    match scalar {
        ScalarValue::Int64(v) => Arc::new(Int64Array::from(vec![*v; len])),
        ScalarValue::Float64(v) => Arc::new(Float64Array::from(vec![*v; len])),
        ScalarValue::Utf8(s) => Arc::new(StringArray::from(vec![s.as_str(); len])),
        ScalarValue::Boolean(b) => Arc::new(BooleanArray::from(vec![*b; len])),
    }
}

// Applies a binary operator to two arrays.
// For comparisons and arithmetic the arrow compute kernels handle mixed
// numeric types.  Boolean ops require both sides to already be BooleanArrays,
// which is guaranteed when the predicate tree is well-typed.
fn apply_op(left: &ArrayRef, op: &BinaryOp, right: &ArrayRef) -> Result<ArrayRef> {
    // &dyn Array implements Datum, so &&dyn Array coerces to &dyn Datum.
    let l: &dyn arrow::array::Array = left.as_ref();
    let r: &dyn arrow::array::Array = right.as_ref();

    match op {
        BinaryOp::Eq => Ok(Arc::new(cmp::eq(&l, &r)?)),
        BinaryOp::NotEq => Ok(Arc::new(cmp::neq(&l, &r)?)),
        BinaryOp::Lt => Ok(Arc::new(cmp::lt(&l, &r)?)),
        BinaryOp::LtEq => Ok(Arc::new(cmp::lt_eq(&l, &r)?)),
        BinaryOp::Gt => Ok(Arc::new(cmp::gt(&l, &r)?)),
        BinaryOp::GtEq => Ok(Arc::new(cmp::gt_eq(&l, &r)?)),

        BinaryOp::And => {
            let lb = left
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| anyhow!("AND requires BooleanArray on the left"))?;
            let rb = right
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| anyhow!("AND requires BooleanArray on the right"))?;
            Ok(Arc::new(boolean::and(lb, rb)?))
        }
        BinaryOp::Or => {
            let lb = left
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| anyhow!("OR requires BooleanArray on the left"))?;
            let rb = right
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| anyhow!("OR requires BooleanArray on the right"))?;
            Ok(Arc::new(boolean::or(lb, rb)?))
        }

        BinaryOp::Add => Ok(numeric::add(&l, &r)?),
        BinaryOp::Sub => Ok(numeric::sub(&l, &r)?),
        BinaryOp::Mul => Ok(numeric::mul(&l, &r)?),
        BinaryOp::Div => Ok(numeric::div(&l, &r)?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical::expr::ScalarValue;

    fn int_batch(values: Vec<i64>) -> RecordBatch {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    #[test]
    fn test_column_lookup() {
        let batch = int_batch(vec![1, 2, 3]);
        let result = evaluate(&Expr::Column("a".to_string()), &batch).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.values(), &[1, 2, 3]);
    }

    #[test]
    fn test_literal_broadcast() {
        let batch = int_batch(vec![1, 2, 3]);
        let result = evaluate(&Expr::Literal(ScalarValue::Int64(42)), &batch).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(arr.values().iter().all(|&v| v == 42));
        assert_eq!(arr.len(), 3);
    }

    #[test]
    fn test_gt_filter() {
        let batch = int_batch(vec![1, 5, 3]);
        let expr = Expr::BinaryExpr {
            left: Box::new(Expr::Column("a".to_string())),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(2))),
        };
        let result = evaluate(&expr, &batch).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            arr.values(),
            &arrow::buffer::BooleanBuffer::from(vec![false, true, true])
        );
    }
}
