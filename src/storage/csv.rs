use std::fs::File;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;

const BATCH_SIZE: usize = 1024;
/// Number of rows sampled to infer column types.
const INFER_ROWS: usize = 100;

/// Reads a CSV file and returns an iterator of [`RecordBatch`]es.
/// Schema (column names and types) is inferred from the header row and the
/// first [`INFER_ROWS`] data rows.  Supported inferred types: `Int64`,
/// `Float64`, and `Utf8` (fallback).
pub fn read_csv(path: &str) -> Result<impl Iterator<Item = Result<RecordBatch>> + use<>> {
    let schema = Arc::new(infer_schema(path)?);
    CsvReader::new(path, schema)
}

// Opens the file a first time just to infer the schema, then closes it.
fn infer_schema(path: &str) -> Result<Schema> {
    let file = File::open(path).with_context(|| format!("failed to open '{path}'"))?;
    let mut reader = csv::Reader::from_reader(file);

    let headers: Vec<String> = reader
        .headers()
        .context("failed to read CSV headers")?
        .iter()
        .map(|s| s.to_string())
        .collect();

    let num_cols = headers.len();
    let mut samples: Vec<Vec<String>> = vec![Vec::new(); num_cols];

    for result in reader.records().take(INFER_ROWS) {
        let record = result.context("failed to read CSV record during schema inference")?;
        for (i, value) in record.iter().enumerate() {
            if i < num_cols {
                samples[i].push(value.to_string());
            }
        }
    }

    let fields: Vec<Field> = headers
        .into_iter()
        .zip(samples.iter())
        .map(|(name, values)| Field::new(&name, infer_type(values), true))
        .collect();

    Ok(Schema::new(fields))
}

// Try Int64 first, then Float64, then fall back to Utf8.
fn infer_type(values: &[String]) -> DataType {
    let non_empty: Vec<&str> = values
        .iter()
        .filter(|v| !v.is_empty())
        .map(String::as_str)
        .collect();

    if non_empty.is_empty() {
        return DataType::Utf8;
    }
    if non_empty.iter().all(|v| v.parse::<i64>().is_ok()) {
        return DataType::Int64;
    }
    if non_empty.iter().all(|v| v.parse::<f64>().is_ok()) {
        return DataType::Float64;
    }
    DataType::Utf8
}

struct CsvReader {
    schema: SchemaRef,
    records: csv::StringRecordsIntoIter<File>,
}

impl CsvReader {
    fn new(path: &str, schema: SchemaRef) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("failed to open '{path}'"))?;
        // `into_records` consumes the reader; headers are skipped automatically
        // because `has_headers` defaults to true in the csv crate.
        let records = csv::Reader::from_reader(file).into_records();
        Ok(Self { schema, records })
    }
}

impl Iterator for CsvReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut rows: Vec<csv::StringRecord> = Vec::with_capacity(BATCH_SIZE);

        for result in self.records.by_ref().take(BATCH_SIZE) {
            match result {
                Ok(record) => rows.push(record),
                Err(e) => return Some(Err(anyhow::anyhow!("failed to read CSV record: {e}"))),
            }
        }

        if rows.is_empty() {
            return None;
        }

        Some(build_batch(Arc::clone(&self.schema), &rows))
    }
}

fn build_batch(schema: SchemaRef, rows: &[csv::StringRecord]) -> Result<RecordBatch> {
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| build_column(field.data_type(), rows, i))
        .collect::<Result<_>>()?;

    RecordBatch::try_new(schema, columns).context("failed to construct RecordBatch")
}

fn build_column(dtype: &DataType, rows: &[csv::StringRecord], col_idx: usize) -> Result<ArrayRef> {
    match dtype {
        DataType::Int64 => {
            let values: Vec<Option<i64>> = rows
                .iter()
                .map(|r| r.get(col_idx).and_then(|v| v.parse().ok()))
                .collect();
            Ok(Arc::new(Int64Array::from(values)))
        }
        DataType::Float64 => {
            let values: Vec<Option<f64>> = rows
                .iter()
                .map(|r| r.get(col_idx).and_then(|v| v.parse().ok()))
                .collect();
            Ok(Arc::new(Float64Array::from(values)))
        }
        _ => {
            let values: Vec<Option<&str>> = rows.iter().map(|r| r.get(col_idx)).collect();
            Ok(Arc::new(StringArray::from(values)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn load_sample() -> Vec<RecordBatch> {
        read_csv("data/sample.csv")
            .expect("failed to open data/sample.csv")
            .collect::<Result<Vec<_>>>()
            .expect("failed to read batches")
    }

    #[test]
    fn test_schema_column_names_and_types() {
        let batches = load_sample();
        assert!(!batches.is_empty());
        let schema = batches[0].schema();

        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);

        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        assert_eq!(schema.field(2).name(), "age");
        assert_eq!(schema.field(2).data_type(), &DataType::Int64);

        assert_eq!(schema.field(3).name(), "score");
        assert_eq!(schema.field(3).data_type(), &DataType::Float64);
    }

    #[test]
    fn test_row_count() {
        let batches = load_sample();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 5);
    }

    #[test]
    fn test_id_column_values() {
        let batches = load_sample();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column should be Int64Array");

        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(4), 5);
    }
}
