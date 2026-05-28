use anyhow::{Result, anyhow};
use arrow::compute::kernels::sort::{SortColumn, SortOptions};
use arrow::compute::{concat_batches, lexsort_to_indices, take_record_batch};

use crate::logical::expr::SortExpr;
use crate::physical::expr::evaluate;
use crate::physical::plan::{BoxedIter, PhysicalPlan};

pub struct SortExec {
    exprs: Vec<SortExpr>,
    input: Box<dyn PhysicalPlan>,
}

impl SortExec {
    pub fn new(exprs: Vec<SortExpr>, input: Box<dyn PhysicalPlan>) -> Self {
        Self { exprs, input }
    }
}

impl PhysicalPlan for SortExec {
    fn execute(&self) -> BoxedIter {
        let exprs = self.exprs.clone();
        let input = self.input.execute();
        Box::new(std::iter::once(run_sort(exprs, input)))
    }
}

fn run_sort(exprs: Vec<SortExpr>, input: BoxedIter) -> Result<arrow::record_batch::RecordBatch> {
    let batches: Vec<_> = input.collect::<Result<_>>()?;
    if batches.is_empty() {
        return Err(anyhow!("sort: no input batches"));
    }

    let schema = batches[0].schema();
    let combined = concat_batches(&schema, &batches)?;

    let sort_cols: Vec<SortColumn> = exprs
        .iter()
        .map(|se| {
            let array = evaluate(&se.expr, &combined)?;
            Ok(SortColumn {
                values: array,
                options: Some(SortOptions {
                    descending: !se.asc,
                    nulls_first: se.asc, // NULLs first for ASC, last for DESC
                }),
            })
        })
        .collect::<Result<_>>()?;

    let indices = lexsort_to_indices(&sort_cols, None)?;
    let sorted = take_record_batch(&combined, &indices)?;
    Ok(sorted)
}
