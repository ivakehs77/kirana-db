use std::time::Instant;

use clap::Parser;
use rustyline::DefaultEditor;
use rustyline::error::ReadlineError;

use kirana_db::display::print_batches;
use kirana_db::execution::context::ExecutionContext;

/// KiranaDB — a columnar SQL query engine.
#[derive(Parser)]
#[command(name = "kirana_db", version, about)]
struct Args {
    /// Register a CSV file as a named table: --csv lineitem=data/lineitem.csv
    #[arg(short = 'c', long, value_name = "NAME=PATH")]
    csv: Vec<String>,

    /// Register a Parquet file as a named table: --parquet orders=data/orders.parquet
    #[arg(short = 'p', long, value_name = "NAME=PATH")]
    parquet: Vec<String>,
}

fn main() {
    let args = Args::parse();

    let mut ctx = ExecutionContext::new();
    let mut registered = 0usize;

    for spec in &args.csv {
        match spec.split_once('=') {
            Some((name, path)) => {
                ctx.register_csv(name, path);
                println!("registered CSV  '{name}' → {path}");
                registered += 1;
            }
            None => eprintln!("bad --csv value '{spec}': expected NAME=PATH"),
        }
    }
    for spec in &args.parquet {
        match spec.split_once('=') {
            Some((name, path)) => {
                ctx.register_parquet(name, path);
                println!("registered Parquet '{name}' → {path}");
                registered += 1;
            }
            None => eprintln!("bad --parquet value '{spec}': expected NAME=PATH"),
        }
    }

    // If nothing was registered, fall back to the sample fixture so the user
    // can try queries immediately without extra flags.
    if registered == 0 && std::path::Path::new("data/sample.csv").exists() {
        ctx.register_csv("sample", "data/sample.csv");
        println!("auto-registered 'sample' → data/sample.csv");
    }

    println!("\nKiranaDB  •  type SQL ending with ';', or \\q to quit\n");

    let mut rl = match DefaultEditor::new() {
        Ok(e) => e,
        Err(e) => {
            eprintln!("failed to start line editor: {e}");
            return;
        }
    };

    let mut buf = String::new(); // accumulates lines until we see a ';'

    loop {
        let prompt = if buf.is_empty() {
            "kirana> "
        } else {
            "     -> "
        };

        let line = match rl.readline(prompt) {
            Ok(l) => l,
            Err(ReadlineError::Interrupted | ReadlineError::Eof) => break,
            Err(e) => {
                eprintln!("readline error: {e}");
                break;
            }
        };

        let trimmed = line.trim();

        if trimmed.eq_ignore_ascii_case("\\q")
            || trimmed.eq_ignore_ascii_case("quit")
            || trimmed.eq_ignore_ascii_case("exit")
        {
            break;
        }

        if trimmed.is_empty() {
            continue;
        }

        let _ = rl.add_history_entry(&line);

        // Append to the accumulation buffer.
        if !buf.is_empty() {
            buf.push(' ');
        }
        buf.push_str(trimmed);

        // Execute once we have a complete statement (ends with ';').
        if buf.ends_with(';') {
            let sql = buf.trim_end_matches(';').trim().to_string();
            buf.clear();
            execute(&ctx, &sql);
        }
    }
}

fn execute(ctx: &ExecutionContext, sql: &str) {
    let start = Instant::now();
    match ctx.sql(sql) {
        Err(e) => eprintln!("error: {e:#}"),
        Ok(iter) => {
            let batches: Vec<_> = iter
                .filter_map(|r| match r {
                    Ok(b) => Some(b),
                    Err(e) => {
                        eprintln!("error: {e:#}");
                        None
                    }
                })
                .collect();
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            print_batches(&batches);
            println!(
                "{} row{} in {:.1}ms",
                total_rows,
                if total_rows == 1 { "" } else { "s" },
                start.elapsed().as_secs_f64() * 1000.0
            );
        }
    }
}
