use anyhow::Result;
use arrow::record_batch::RecordBatch;

use crate::physical::plan::{BoxedIter, PhysicalPlan};
use crate::storage;

/// Reads a CSV file and emits its rows as a stream of [`RecordBatch`]es.
///
/// If `projection` is `Some`, only the named columns are emitted; columns
/// not present in the file are silently ignored.
pub struct CsvScanExec {
    path: String,
    projection: Option<Vec<String>>,
}

impl CsvScanExec {
    pub fn new(path: &str, projection: Option<Vec<String>>) -> Self {
        Self {
            path: path.to_string(),
            projection,
        }
    }
}

impl PhysicalPlan for CsvScanExec {
    fn execute(&self) -> BoxedIter {
        let path = self.path.clone();
        let projection = self.projection.clone();
        match storage::read_csv(&path) {
            Ok(iter) => Box::new(iter.map(move |r| apply_projection(r, projection.as_deref()))),
            Err(e) => Box::new(std::iter::once(Err(e))),
        }
    }
}

/// Reads a Parquet file and emits its rows as a stream of [`RecordBatch`]es.
///
/// Projection is pushed all the way to the storage layer — only the requested
/// columns are decoded from the file.
pub struct ParquetScanExec {
    path: String,
    projection: Option<Vec<String>>,
}

impl ParquetScanExec {
    pub fn new(path: &str, projection: Option<Vec<String>>) -> Self {
        Self {
            path: path.to_string(),
            projection,
        }
    }
}

impl PhysicalPlan for ParquetScanExec {
    fn execute(&self) -> BoxedIter {
        let path = self.path.clone();
        let projection = self.projection.clone();
        match storage::read_parquet(&path, projection.as_deref()) {
            Ok(iter) => Box::new(iter),
            Err(e) => Box::new(std::iter::once(Err(e))),
        }
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Keep only the columns listed in `projection` from a batch.
/// Unknown column names are silently skipped.
fn apply_projection(
    batch_result: Result<RecordBatch>,
    projection: Option<&[String]>,
) -> Result<RecordBatch> {
    let batch = batch_result?;
    let Some(cols) = projection else {
        return Ok(batch);
    };
    let schema = batch.schema();
    let indices: Vec<usize> = cols
        .iter()
        .filter_map(|name| schema.index_of(name).ok())
        .collect();
    if indices.is_empty() || indices.len() == schema.fields().len() {
        return Ok(batch);
    }
    Ok(batch.project(&indices)?)
}
