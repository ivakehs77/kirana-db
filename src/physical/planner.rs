use std::collections::HashMap;

use anyhow::{Result, anyhow};

use crate::logical::plan::LogicalPlan;
use crate::physical::aggregate::HashAggregateExec;
use crate::physical::filter::FilterExec;
use crate::physical::join::HashJoinExec;
use crate::physical::plan::PhysicalPlan;
use crate::physical::project::ProjectionExec;
use crate::physical::scan::{CsvScanExec, ParquetScanExec};
use crate::physical::sort::SortExec;

/// Translates a [`LogicalPlan`] tree into an executable [`PhysicalPlan`] tree.
///
/// `tables` maps registered table names to their file paths.
pub fn create_physical_plan(
    logical: &LogicalPlan,
    tables: &HashMap<String, String>,
) -> Result<Box<dyn PhysicalPlan>> {
    match logical {
        LogicalPlan::Scan { table, projection } => {
            let path = tables
                .get(table)
                .ok_or_else(|| anyhow!("table '{table}' is not registered"))?;
            let proj = projection.clone();
            // Dispatch to the right executor based on file extension.
            if path.ends_with(".parquet") {
                Ok(Box::new(ParquetScanExec::new(path, proj)))
            } else {
                Ok(Box::new(CsvScanExec::new(path, proj)))
            }
        }
        LogicalPlan::Filter { predicate, input } => {
            let input = create_physical_plan(input, tables)?;
            Ok(Box::new(FilterExec::new(predicate.clone(), input)))
        }
        LogicalPlan::Projection { exprs, input } => {
            let input = create_physical_plan(input, tables)?;
            Ok(Box::new(ProjectionExec::new(exprs.clone(), input)))
        }
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            input,
        } => {
            let input = create_physical_plan(input, tables)?;
            Ok(Box::new(HashAggregateExec::new(
                group_exprs.clone(),
                aggr_exprs.clone(),
                input,
            )))
        }
        LogicalPlan::Join {
            join_type,
            left,
            right,
            on,
        } => {
            let left = create_physical_plan(left, tables)?;
            let right = create_physical_plan(right, tables)?;
            Ok(Box::new(HashJoinExec::new(
                join_type.clone(),
                left,
                right,
                on.clone(),
            )))
        }
        LogicalPlan::Sort { exprs, input } => {
            let input = create_physical_plan(input, tables)?;
            Ok(Box::new(SortExec::new(exprs.clone(), input)))
        }
    }
}
