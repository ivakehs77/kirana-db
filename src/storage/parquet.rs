use std::fs::File;

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

const BATCH_SIZE: usize = 1024;

/// Reads a Parquet file and returns an iterator of [`RecordBatch`]es.
///
/// If `projection` is `Some`, only the named columns are read from disk.
/// Column names that do not exist in the file are silently ignored.
pub fn read_parquet(
    path: &str,
    projection: Option<&[String]>,
) -> Result<impl Iterator<Item = Result<RecordBatch>> + use<>> {
    let file = File::open(path).with_context(|| format!("failed to open '{path}'"))?;

    let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .context("failed to read Parquet metadata")?
        .with_batch_size(BATCH_SIZE);

    if let Some(cols) = projection {
        // Build a projection mask by mapping column names to root-field indices.
        // Unknown column names are silently skipped — the scan may be asked for
        // columns that belong to a different table in a join.
        let mask = {
            let parquet_schema = builder.parquet_schema();
            let root_fields = parquet_schema.root_schema().get_fields();
            let indices: Vec<usize> = cols
                .iter()
                .filter_map(|name| root_fields.iter().position(|f| f.name() == name.as_str()))
                .collect();
            ProjectionMask::roots(parquet_schema, indices)
        };
        builder = builder.with_projection(mask);
    }

    let reader = builder.build().context("failed to build Parquet reader")?;
    Ok(reader.map(|r| r.map_err(anyhow::Error::from)))
}
