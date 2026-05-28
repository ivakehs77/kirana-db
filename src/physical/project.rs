use std::sync::Arc;

use anyhow::Result;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::logical::expr::Expr;
use crate::physical::expr::evaluate;
use crate::physical::plan::{BoxedIter, PhysicalPlan};

/// Evaluates a fixed list of expressions and emits only those columns.
pub struct ProjectionExec {
    exprs: Vec<Expr>,
    input: Box<dyn PhysicalPlan>,
}

impl ProjectionExec {
    pub fn new(exprs: Vec<Expr>, input: Box<dyn PhysicalPlan>) -> Self {
        Self { exprs, input }
    }
}

impl PhysicalPlan for ProjectionExec {
    fn execute(&self) -> BoxedIter {
        let exprs = self.exprs.clone();
        Box::new(
            self.input
                .execute()
                .map(move |result| project_batch(&exprs, &result?)),
        )
    }
}

fn project_batch(exprs: &[Expr], batch: &RecordBatch) -> Result<RecordBatch> {
    let arrays = exprs
        .iter()
        .map(|e| evaluate(e, batch))
        .collect::<Result<Vec<_>>>()?;

    // Derive field names from the expression; Column exprs keep the original name.
    let fields: Vec<Field> = exprs
        .iter()
        .zip(arrays.iter())
        .map(|(expr, arr)| {
            let name = match expr {
                Expr::Column(n) => n.as_str(),
                _ => "expr",
            };
            Field::new(name, arr.data_type().clone(), true)
        })
        .collect();

    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, arrays)?)
}
