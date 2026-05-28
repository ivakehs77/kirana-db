/// TPC-H–style benchmarks comparing KiranaDB against SQLite.
///
/// KiranaDB reads from CSV on every query (no caching layer yet), while SQLite
/// runs against an in-memory database pre-loaded with the same data.  The
/// comparison shows the cost of our vectorized execution versus a mature engine,
/// and makes the I/O overhead visible.
///
/// Run:  cargo bench
/// HTML: target/criterion/report/index.html
use std::io::BufRead;

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use kirana_db::execution::context::ExecutionContext;
use rusqlite::Connection;

const LINEITEM_PATH: &str = "data/tpch_sf001/lineitem.csv";

// ── Query strings ─────────────────────────────────────────────────────────────

/// Q1 (simplified): group-by aggregate over lineitem.
const Q1: &str = "SELECT l_returnflag, l_linestatus, COUNT(*), SUM(l_quantity) \
                  FROM lineitem GROUP BY l_returnflag, l_linestatus";

/// Q6: filter + SUM over an arithmetic expression.
const Q6: &str = "SELECT SUM(l_extendedprice * l_discount) \
                  FROM lineitem WHERE l_quantity < 24.0";

// ── KiranaDB helpers ──────────────────────────────────────────────────────────

fn kirana_ctx() -> ExecutionContext {
    let mut ctx = ExecutionContext::new();
    ctx.register_csv("lineitem", LINEITEM_PATH);
    ctx
}

fn run_kirana(ctx: &ExecutionContext, sql: &str) {
    let batches = ctx
        .sql(sql)
        .expect("sql failed")
        .collect::<anyhow::Result<Vec<_>>>()
        .expect("execution failed");
    black_box(batches);
}

// ── SQLite helpers ────────────────────────────────────────────────────────────

/// Load `lineitem.csv` into an in-memory SQLite database and return the
/// connection.  This setup cost is intentionally excluded from benchmark timing.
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

    let file = std::fs::File::open(LINEITEM_PATH).expect("run `cargo run --bin gen_tpch` first");
    let mut lines = std::io::BufReader::new(file).lines();
    let _ = lines.next(); // skip header

    {
        let mut stmt = conn
            .prepare(
                "INSERT INTO lineitem \
                 (l_orderkey, l_quantity, l_extendedprice, l_discount, l_returnflag, l_linestatus) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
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

// ── Benchmarks ────────────────────────────────────────────────────────────────

fn bench_q1(c: &mut Criterion) {
    // Setup (not timed)
    let ctx = kirana_ctx();
    let conn = sqlite_lineitem();

    let mut group = c.benchmark_group("Q1 group-by aggregate");

    group.bench_function("kirana_db (CSV read + execute)", |b| {
        b.iter(|| run_kirana(&ctx, Q1));
    });

    group.bench_function("sqlite (in-memory)", |b| {
        b.iter(|| {
            let mut stmt = conn.prepare(Q1).unwrap();
            let rows: Vec<_> = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, f64>(3)?,
                    ))
                })
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            black_box(rows)
        });
    });

    group.finish();
}

fn bench_q6(c: &mut Criterion) {
    // Setup (not timed)
    let ctx = kirana_ctx();
    let conn = sqlite_lineitem();

    let mut group = c.benchmark_group("Q6 filter + sum(expr)");

    group.bench_function("kirana_db (CSV read + execute)", |b| {
        b.iter(|| run_kirana(&ctx, Q6));
    });

    group.bench_function("sqlite (in-memory)", |b| {
        b.iter(|| {
            let result: f64 = conn.query_row(Q6, [], |row| row.get(0)).unwrap();
            black_box(result)
        });
    });

    group.finish();
}

criterion_group!(benches, bench_q1, bench_q6);
criterion_main!(benches);
