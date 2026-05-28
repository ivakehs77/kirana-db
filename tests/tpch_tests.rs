/// End-to-end correctness checks: run Q1 and Q6 on kirana_db and compare
/// results to the same queries run through rusqlite on the same data.
use anyhow::Result;
use arrow::array::{Float64Array, Int64Array, StringArray};
use kirana_db::execution::context::ExecutionContext;
use rusqlite::Connection;
use std::io::BufRead;

const LINEITEM_PATH: &str = "data/tpch_sf001/lineitem.csv";

const Q1: &str = "SELECT l_returnflag, l_linestatus, COUNT(*), SUM(l_quantity) \
                  FROM lineitem GROUP BY l_returnflag, l_linestatus";

const Q6: &str = "SELECT SUM(l_extendedprice * l_discount) \
                  FROM lineitem WHERE l_quantity < 24.0";

// ── helpers ───────────────────────────────────────────────────────────────────

fn kirana_ctx() -> ExecutionContext {
    let mut ctx = ExecutionContext::new();
    ctx.register_csv("lineitem", LINEITEM_PATH);
    ctx
}

fn sqlite_lineitem() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE lineitem (
            l_orderkey      INTEGER,
            l_quantity      REAL,
            l_extendedprice REAL,
            l_discount      REAL,
            l_returnflag    TEXT,
            l_linestatus    TEXT
        )",
    )
    .unwrap();

    let file = std::fs::File::open(LINEITEM_PATH)
        .expect("run `cargo run --bin gen_tpch` to generate test data");
    let mut lines = std::io::BufReader::new(file).lines();
    let _ = lines.next(); // skip header

    {
        let mut stmt = conn
            .prepare("INSERT INTO lineitem VALUES (?1, ?2, ?3, ?4, ?5, ?6)")
            .unwrap();
        for line in lines {
            let line = line.unwrap();
            let cols: Vec<&str> = line.splitn(6, ',').collect();
            if cols.len() < 6 {
                continue;
            }
            stmt.execute(rusqlite::params![
                cols[0].parse::<i64>().unwrap_or(0),
                cols[1].parse::<f64>().unwrap_or(0.0),
                cols[2].parse::<f64>().unwrap_or(0.0),
                cols[3].parse::<f64>().unwrap_or(0.0),
                cols[4].trim(),
                cols[5].trim(),
            ])
            .unwrap();
        }
    } // stmt dropped here, borrow of conn ends

    conn
}

// ── Q6: single scalar result, easy to compare exactly ────────────────────────

#[test]
fn test_q6_matches_sqlite() {
    let ctx = kirana_ctx();
    let conn = sqlite_lineitem();

    // kirana_db result
    let batches = ctx
        .sql(Q6)
        .expect("kirana Q6 failed")
        .collect::<Result<Vec<_>>>()
        .expect("kirana Q6 execution failed");
    assert_eq!(batches.len(), 1);
    let kirana_sum = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0);

    // SQLite result
    let sqlite_sum: f64 = conn
        .query_row(Q6, [], |row| row.get(0))
        .expect("sqlite Q6 failed");

    assert!(
        (kirana_sum - sqlite_sum).abs() < 1.0,
        "Q6 mismatch: kirana={kirana_sum:.4} sqlite={sqlite_sum:.4}"
    );
}

// ── Q1: multi-row result, compare group totals ────────────────────────────────

#[test]
fn test_q1_row_count_matches_sqlite() {
    let ctx = kirana_ctx();
    let conn = sqlite_lineitem();

    // kirana_db: collect all groups
    let batches = ctx
        .sql(Q1)
        .expect("kirana Q1 failed")
        .collect::<Result<Vec<_>>>()
        .expect("kirana Q1 execution failed");
    let kirana_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

    // SQLite: count groups
    let sqlite_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM (SELECT l_returnflag, l_linestatus FROM lineitem GROUP BY l_returnflag, l_linestatus)",
            [],
            |row| row.get(0),
        )
        .unwrap();

    assert_eq!(
        kirana_rows, sqlite_rows as usize,
        "Q1 group count mismatch: kirana={kirana_rows} sqlite={sqlite_rows}"
    );
}

#[test]
fn test_q1_total_count_matches_sqlite() {
    let ctx = kirana_ctx();
    let conn = sqlite_lineitem();

    // kirana_db: sum the COUNT(*) column across all groups
    let batches = ctx
        .sql(Q1)
        .expect("kirana Q1 failed")
        .collect::<Result<Vec<_>>>()
        .expect("kirana Q1 execution failed");
    let kirana_total: i64 = batches
        .iter()
        .flat_map(|b| {
            let col = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..b.num_rows()).map(|i| col.value(i))
        })
        .sum();

    // SQLite: total row count
    let sqlite_total: i64 = conn
        .query_row("SELECT COUNT(*) FROM lineitem", [], |row| row.get(0))
        .unwrap();

    assert_eq!(
        kirana_total, sqlite_total,
        "Q1 total count mismatch: kirana={kirana_total} sqlite={sqlite_total}"
    );
}

#[test]
fn test_q1_returnflag_values_are_valid() {
    let ctx = kirana_ctx();
    let batches = ctx
        .sql(Q1)
        .expect("kirana Q1 failed")
        .collect::<Result<Vec<_>>>()
        .expect("kirana Q1 execution failed");

    let valid = ["A", "N", "R"];
    for batch in &batches {
        let flags = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            assert!(
                valid.contains(&flags.value(i)),
                "unexpected l_returnflag: {}",
                flags.value(i)
            );
        }
    }
}
