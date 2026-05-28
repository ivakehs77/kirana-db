use anyhow::anyhow;
use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;

use crate::logical::expr::Expr;
use crate::physical::expr::evaluate;
use crate::physical::plan::{BoxedIter, PhysicalPlan};

/// Keeps only rows where `predicate` evaluates to true.
pub struct FilterExec {
    predicate: Expr,
    input: Box<dyn PhysicalPlan>,
}

impl FilterExec {
    pub fn new(predicate: Expr, input: Box<dyn PhysicalPlan>) -> Self {
        Self { predicate, input }
    }
}

impl PhysicalPlan for FilterExec {
    fn execute(&self) -> BoxedIter {
        let predicate = self.predicate.clone();
        Box::new(self.input.execute().map(move |result| {
            let batch = result?;
            let mask_arr = evaluate(&predicate, &batch)?;
            let mask = mask_arr
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| anyhow!("filter predicate must evaluate to a BooleanArray"))?;
            Ok(filter_record_batch(&batch, mask)?)
        }))
    }
}
