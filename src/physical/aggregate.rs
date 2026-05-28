use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use arrow::array::{ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::logical::expr::{AggregateExpr, AggregateFunction, Expr, ScalarValue};
use crate::physical::expr::evaluate;
use crate::physical::plan::{BoxedIter, PhysicalPlan};

/// Hash-based, single-phase, in-memory aggregation.
///
/// Groups all input rows by `group_exprs` and accumulates each `aggr_exprs`
/// into one result row per group.  An empty `group_exprs` means the whole
/// input is a single group (e.g. `SELECT COUNT(*) FROM t`).
pub struct HashAggregateExec {
    group_exprs: Vec<Expr>,
    aggr_exprs: Vec<AggregateExpr>,
    input: Box<dyn PhysicalPlan>,
}

impl HashAggregateExec {
    pub fn new(
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        input: Box<dyn PhysicalPlan>,
    ) -> Self {
        Self {
            group_exprs,
            aggr_exprs,
            input,
        }
    }
}

impl PhysicalPlan for HashAggregateExec {
    fn execute(&self) -> BoxedIter {
        let group_exprs = self.group_exprs.clone();
        let aggr_exprs = self.aggr_exprs.clone();
        let input = self.input.execute();
        Box::new(std::iter::once(run_aggregate(
            group_exprs,
            aggr_exprs,
            input,
        )))
    }
}

// ── Group-key value ───────────────────────────────────────────────────────────

/// A hashable representation of one column value used as a group key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GroupValue {
    Int64(i64),
    Utf8(String),
    Boolean(bool),
    Null,
}

fn row_to_group_value(array: &dyn arrow::array::Array, row: usize) -> Result<GroupValue> {
    if array.is_null(row) {
        return Ok(GroupValue::Null);
    }
    match array.data_type() {
        DataType::Int64 => Ok(GroupValue::Int64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row),
        )),
        DataType::Utf8 => Ok(GroupValue::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        )),
        DataType::Boolean => Ok(GroupValue::Boolean(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(row),
        )),
        other => Err(anyhow!("GROUP BY does not support column type '{other}'")),
    }
}

// ── Accumulator ───────────────────────────────────────────────────────────────

/// Running state for one aggregate function applied to one group.
///
/// All numeric aggregates (SUM, MIN, MAX, AVG) accumulate into `f64` and
/// cast back to the original `DataType` when producing the result.  This
/// is lossless for Float64 and for Int64 values up to 2^53.
#[derive(Debug, Clone)]
enum Accumulator {
    Sum {
        total: f64,
        dtype: DataType,
    },
    Count(i64),
    Avg {
        sum: f64,
        count: i64,
    },
    Min {
        value: f64,
        has_value: bool,
        dtype: DataType,
    },
    Max {
        value: f64,
        has_value: bool,
        dtype: DataType,
    },
}

impl Accumulator {
    fn new(func: &AggregateFunction, arg_dtype: &DataType) -> Self {
        match func {
            AggregateFunction::Sum => Accumulator::Sum {
                total: 0.0,
                dtype: arg_dtype.clone(),
            },
            AggregateFunction::Count => Accumulator::Count(0),
            AggregateFunction::Avg => Accumulator::Avg { sum: 0.0, count: 0 },
            AggregateFunction::Min => Accumulator::Min {
                value: f64::INFINITY,
                has_value: false,
                dtype: arg_dtype.clone(),
            },
            AggregateFunction::Max => Accumulator::Max {
                value: f64::NEG_INFINITY,
                has_value: false,
                dtype: arg_dtype.clone(),
            },
        }
    }

    fn update(&mut self, array: &dyn arrow::array::Array, row: usize) -> Result<()> {
        if array.is_null(row) {
            return Ok(()); // SQL aggregates ignore NULL inputs (except COUNT(*))
        }
        match self {
            Accumulator::Count(c) => *c += 1,
            _ => {
                let v = as_f64(array, row)?;
                match self {
                    Accumulator::Sum { total, .. } => *total += v,
                    Accumulator::Avg { sum, count } => {
                        *sum += v;
                        *count += 1;
                    }
                    Accumulator::Min {
                        value, has_value, ..
                    } => {
                        if !*has_value || v < *value {
                            *value = v;
                            *has_value = true;
                        }
                    }
                    Accumulator::Max {
                        value, has_value, ..
                    } => {
                        if !*has_value || v > *value {
                            *value = v;
                            *has_value = true;
                        }
                    }
                    Accumulator::Count(_) => unreachable!(),
                }
            }
        }
        Ok(())
    }

    fn result(&self) -> ScalarValue {
        match self {
            Accumulator::Sum { total, dtype } => {
                if *dtype == DataType::Int64 {
                    ScalarValue::Int64(*total as i64)
                } else {
                    ScalarValue::Float64(*total)
                }
            }
            Accumulator::Count(c) => ScalarValue::Int64(*c),
            Accumulator::Avg { sum, count } => {
                if *count == 0 {
                    ScalarValue::Float64(f64::NAN)
                } else {
                    ScalarValue::Float64(sum / *count as f64)
                }
            }
            Accumulator::Min {
                value,
                has_value,
                dtype,
            }
            | Accumulator::Max {
                value,
                has_value,
                dtype,
            } => {
                if !has_value {
                    return ScalarValue::Float64(0.0);
                }
                if *dtype == DataType::Int64 {
                    ScalarValue::Int64(*value as i64)
                } else {
                    ScalarValue::Float64(*value)
                }
            }
        }
    }

    fn result_dtype(&self) -> DataType {
        match self {
            Accumulator::Sum { dtype, .. }
            | Accumulator::Min { dtype, .. }
            | Accumulator::Max { dtype, .. } => dtype.clone(),
            Accumulator::Count(_) => DataType::Int64,
            Accumulator::Avg { .. } => DataType::Float64,
        }
    }
}

fn as_f64(array: &dyn arrow::array::Array, row: usize) -> Result<f64> {
    match array.data_type() {
        DataType::Int64 => Ok(array
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row) as f64),
        DataType::Float64 => Ok(array
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(row)),
        other => Err(anyhow!(
            "aggregate function does not support column type '{other}'"
        )),
    }
}

// ── Core aggregation logic ────────────────────────────────────────────────────

fn run_aggregate(
    group_exprs: Vec<Expr>,
    aggr_exprs: Vec<AggregateExpr>,
    input: BoxedIter,
) -> Result<RecordBatch> {
    // group key → one accumulator per aggregate expression
    let mut state: HashMap<Vec<GroupValue>, Vec<Accumulator>> = HashMap::new();
    // Data types of the aggregate arguments; filled on the first batch.
    let mut aggr_arg_dtypes: Vec<DataType> = Vec::new();
    let no_group_by = group_exprs.is_empty();

    for batch_result in input {
        let batch = batch_result?;

        let group_arrays: Vec<ArrayRef> = group_exprs
            .iter()
            .map(|e| evaluate(e, &batch))
            .collect::<Result<_>>()?;

        let aggr_arrays: Vec<ArrayRef> = aggr_exprs
            .iter()
            .map(|ae| evaluate(&ae.arg, &batch))
            .collect::<Result<_>>()?;

        if aggr_arg_dtypes.is_empty() {
            aggr_arg_dtypes = aggr_arrays.iter().map(|a| a.data_type().clone()).collect();
        }

        for row in 0..batch.num_rows() {
            let key: Vec<GroupValue> = group_arrays
                .iter()
                .map(|a| row_to_group_value(a.as_ref(), row))
                .collect::<Result<_>>()?;

            let accs = state.entry(key).or_insert_with(|| {
                aggr_exprs
                    .iter()
                    .zip(aggr_arg_dtypes.iter())
                    .map(|(ae, dt)| Accumulator::new(&ae.func, dt))
                    .collect()
            });

            for (acc, arr) in accs.iter_mut().zip(aggr_arrays.iter()) {
                acc.update(arr.as_ref(), row)?;
            }
        }
    }

    // A query with no GROUP BY always emits exactly one output row, even on
    // an empty input (e.g. COUNT(*) over an empty table returns 0).
    if no_group_by && state.is_empty() {
        let dtypes: Vec<DataType> = if aggr_arg_dtypes.is_empty() {
            aggr_exprs.iter().map(|_| DataType::Int64).collect()
        } else {
            aggr_arg_dtypes
        };
        let defaults: Vec<Accumulator> = aggr_exprs
            .iter()
            .zip(dtypes.iter())
            .map(|(ae, dt)| Accumulator::new(&ae.func, dt))
            .collect();
        state.insert(vec![], defaults);
    }

    build_result_batch(&group_exprs, &aggr_exprs, state)
}

fn build_result_batch(
    group_exprs: &[Expr],
    aggr_exprs: &[AggregateExpr],
    state: HashMap<Vec<GroupValue>, Vec<Accumulator>>,
) -> Result<RecordBatch> {
    let rows: Vec<(Vec<GroupValue>, Vec<Accumulator>)> = state.into_iter().collect();
    let num_rows = rows.len();

    let mut fields: Vec<Field> = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();

    // Group-by output columns
    for (col_i, expr) in group_exprs.iter().enumerate() {
        let name = match expr {
            Expr::Column(n) => n.clone(),
            _ => format!("group_{col_i}"),
        };
        let values: Vec<GroupValue> = rows.iter().map(|(k, _)| k[col_i].clone()).collect();
        let (array, dtype) = group_values_to_array(values, num_rows);
        fields.push(Field::new(&name, dtype, true));
        columns.push(array);
    }

    // Aggregate result columns
    for (aggr_i, aggr_expr) in aggr_exprs.iter().enumerate() {
        let scalars: Vec<ScalarValue> =
            rows.iter().map(|(_, accs)| accs[aggr_i].result()).collect();
        let dtype = rows
            .first()
            .map(|(_, accs)| accs[aggr_i].result_dtype())
            .unwrap_or(DataType::Int64);
        let array = scalar_values_to_array(scalars, &dtype);
        fields.push(Field::new(&aggr_expr.name, dtype, true));
        columns.push(array);
    }

    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn group_values_to_array(values: Vec<GroupValue>, _num_rows: usize) -> (ArrayRef, DataType) {
    let dtype = values
        .iter()
        .find_map(|v| match v {
            GroupValue::Int64(_) => Some(DataType::Int64),
            GroupValue::Utf8(_) => Some(DataType::Utf8),
            GroupValue::Boolean(_) => Some(DataType::Boolean),
            GroupValue::Null => None,
        })
        .unwrap_or(DataType::Utf8);

    match dtype {
        DataType::Int64 => {
            let arr: Vec<Option<i64>> = values
                .iter()
                .map(|v| match v {
                    GroupValue::Int64(i) => Some(*i),
                    _ => None,
                })
                .collect();
            (Arc::new(Int64Array::from(arr)), DataType::Int64)
        }
        DataType::Boolean => {
            let arr: Vec<Option<bool>> = values
                .iter()
                .map(|v| match v {
                    GroupValue::Boolean(b) => Some(*b),
                    _ => None,
                })
                .collect();
            (Arc::new(BooleanArray::from(arr)), DataType::Boolean)
        }
        _ => {
            let arr: Vec<Option<&str>> = values
                .iter()
                .map(|v| match v {
                    GroupValue::Utf8(s) => Some(s.as_str()),
                    _ => None,
                })
                .collect();
            (Arc::new(StringArray::from(arr)), DataType::Utf8)
        }
    }
}

fn scalar_values_to_array(scalars: Vec<ScalarValue>, dtype: &DataType) -> ArrayRef {
    match dtype {
        DataType::Float64 => {
            let arr: Vec<f64> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::Float64(f) => *f,
                    ScalarValue::Int64(i) => *i as f64,
                    _ => 0.0,
                })
                .collect();
            Arc::new(Float64Array::from(arr))
        }
        _ => {
            // Default to Int64 for Count and integer Sum/Min/Max.
            let arr: Vec<i64> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::Int64(i) => *i,
                    ScalarValue::Float64(f) => *f as i64,
                    _ => 0,
                })
                .collect();
            Arc::new(Int64Array::from(arr))
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::context::ExecutionContext;
    use anyhow::Result;

    fn make_ctx() -> ExecutionContext {
        let mut ctx = ExecutionContext::new();
        ctx.register_csv("sample", "data/sample.csv");
        ctx
    }

    fn run_single_batch(ctx: &ExecutionContext, sql: &str) -> RecordBatch {
        ctx.sql(sql)
            .expect("sql failed")
            .collect::<Result<Vec<_>>>()
            .expect("execution failed")
            .into_iter()
            .next()
            .expect("no output batch")
    }

    #[test]
    fn test_count_star() {
        let batch = run_single_batch(&make_ctx(), "SELECT COUNT(*) FROM sample");
        assert_eq!(batch.num_rows(), 1);
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 5);
    }

    #[test]
    fn test_sum_integer_column() {
        // ages: 30 + 25 + 35 + 28 + 32 = 150
        let batch = run_single_batch(&make_ctx(), "SELECT SUM(age) FROM sample");
        assert_eq!(batch.num_rows(), 1);
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 150);
    }
}
