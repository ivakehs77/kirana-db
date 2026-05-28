use arrow::array::{Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;

/// Format a single cell value as a string.
pub fn format_cell(col: &dyn Array, row: usize) -> String {
    if col.is_null(row) {
        return "NULL".to_string();
    }
    match col.data_type() {
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Float64 => {
            let v = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row);
            // Show up to 6 significant digits; strip trailing zeros after decimal.
            format!("{v:.6}")
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_string()
        }
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Boolean => {
            let v = col
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .unwrap()
                .value(row);
            if v { "true" } else { "false" }.to_string()
        }
        other => format!("({other})"),
    }
}

/// Print a slice of [`RecordBatch`]es as a formatted ASCII table.
///
/// If `batches` is empty or all batches have zero rows, prints a message
/// indicating no results.
pub fn print_batches(batches: &[RecordBatch]) {
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if batches.is_empty() || total_rows == 0 {
        println!("(no rows)");
        return;
    }

    let schema = batches[0].schema();
    let num_cols = schema.fields().len();

    // Compute column widths: at least as wide as the header, then expand for data.
    let mut widths: Vec<usize> = schema.fields().iter().map(|f| f.name().len()).collect();

    for batch in batches {
        for (col_i, width) in widths.iter_mut().enumerate().take(num_cols) {
            let col = batch.column(col_i);
            for row in 0..batch.num_rows() {
                let cell = format_cell(col.as_ref(), row);
                *width = (*width).max(cell.len());
            }
        }
    }

    let sep = build_separator(&widths);
    let header = build_row(
        &schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        &widths,
    );

    println!("{sep}");
    println!("{header}");
    println!("{sep}");

    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = (0..num_cols)
                .map(|c| format_cell(batch.column(c).as_ref(), row))
                .collect();
            let cell_refs: Vec<&str> = cells.iter().map(String::as_str).collect();
            println!("{}", build_row(&cell_refs, &widths));
        }
    }

    println!("{sep}");
}

fn build_separator(widths: &[usize]) -> String {
    let parts: Vec<String> = widths.iter().map(|&w| "-".repeat(w + 2)).collect();
    format!("+{}+", parts.join("+"))
}

fn build_row(cells: &[&str], widths: &[usize]) -> String {
    let parts: Vec<String> = cells
        .iter()
        .zip(widths.iter())
        .map(|(&cell, &w)| format!(" {cell:<w$} "))
        .collect();
    format!("|{}|", parts.join("|"))
}
