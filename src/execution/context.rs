use std::collections::HashMap;

use anyhow::Result;

use crate::logical::builder::statement_to_logical_plan;
use crate::optimizer::optimize;
use crate::parser::sql::parse_sql;
use crate::physical::plan::BoxedIter;
use crate::physical::planner::create_physical_plan;

/// The top-level entry point for running queries.
///
/// Register CSV or Parquet files as named tables, then call [`sql`] to execute
/// a query.
pub struct ExecutionContext {
    /// table name → file path on disk
    tables: HashMap<String, String>,
}

impl ExecutionContext {
    pub fn new() -> Self {
        Self {
            tables: HashMap::new(),
        }
    }

    /// Register a CSV file under `name` so queries can refer to it.
    pub fn register_csv(&mut self, name: &str, path: &str) {
        self.tables.insert(name.to_string(), path.to_string());
    }

    /// Register a Parquet file under `name` so queries can refer to it.
    pub fn register_parquet(&mut self, name: &str, path: &str) {
        self.tables.insert(name.to_string(), path.to_string());
    }

    /// Parse `query`, build a logical plan, optimize it, lower it to a physical
    /// plan, and return an iterator of [`RecordBatch`]es.
    pub fn sql(&self, query: &str) -> Result<BoxedIter> {
        let stmt = parse_sql(query)?;
        let logical = statement_to_logical_plan(&stmt)?;
        let logical = optimize(logical);
        let physical = create_physical_plan(&logical, &self.tables)?;
        Ok(physical.execute())
    }
}

impl Default for ExecutionContext {
    fn default() -> Self {
        Self::new()
    }
}
