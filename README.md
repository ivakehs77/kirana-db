# KiranaDB

A columnar SQL query engine written from scratch in Rust.

Named after the *kirana* — the corner stores of Nepal and India that sell groceries and essentials. The idea: not trying to be Postgres or DuckDB. Just a clean, honest little shop that does its job well.

---

## What's a kirana?

A kirana is a small neighbourhood shop, usually family-run, that stocks exactly what the local community needs. It does not try to be a supermarket. KiranaDB takes the same philosophy: a focused, well-built query engine that covers the core of SQL without reaching for scope it doesn't need.

---

## Features

- **SQL parser** — powered by `sqlparser-rs`; parses SELECT, WHERE, GROUP BY, ORDER BY, and JOIN
- **Columnar execution** — all data flows as Apache Arrow `RecordBatch`es
- **Pull-based (Volcano-style) execution** — operators pull batches from their children; no push plumbing
- **CSV and Parquet** — both formats supported as table sources
- **Hash aggregation** — `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` with GROUP BY
- **Hash join** — inner join and left/right outer joins via build-then-probe
- **In-memory sort** — ORDER BY with ASC/DESC per column
- **Query optimizer** — two passes: predicate pushdown and projection pushdown (column pruning)
- **Interactive REPL** — `rustyline`-powered prompt with multi-line query support and elapsed-time display
- **Benchmarks** — `criterion` benchmarks comparing KiranaDB vs SQLite on TPC-H Q1 and Q6

---

## Architecture

A query travels through the engine in this sequence:

```
SQL string
    │
    ▼
┌──────────┐
│  parser  │  sqlparser-rs → sqlparser AST
└──────────┘
    │
    ▼
┌─────────────────┐
│ logical builder │  AST → LogicalPlan tree
└─────────────────┘
    │
    ▼
┌───────────┐
│ optimizer │  predicate pushdown → projection pushdown
└───────────┘
    │
    ▼
┌──────────────────┐
│ physical planner │  LogicalPlan → PhysicalPlan tree
└──────────────────┘
    │
    ▼
┌───────────┐
│ execution │  Iterator<Result<RecordBatch>>
└───────────┘
    │
    ▼
  output
```

### Physical operators

| Operator             | File                          | Description                                       |
|----------------------|-------------------------------|---------------------------------------------------|
| `CsvScanExec`        | `src/physical/scan.rs`        | Reads CSV; applies column projection              |
| `ParquetScanExec`    | `src/physical/scan.rs`        | Reads Parquet with `ProjectionMask` column pruning|
| `FilterExec`         | `src/physical/filter.rs`      | Row-level predicate evaluation over Arrow arrays  |
| `ProjectionExec`     | `src/physical/project.rs`     | Column selection and expression evaluation        |
| `HashAggregateExec`  | `src/physical/aggregate.rs`   | Hash-map keyed by group columns                   |
| `HashJoinExec`       | `src/physical/join.rs`        | Build left side → probe right side                |
| `SortExec`           | `src/physical/sort.rs`        | `concat_batches` → `lexsort_to_indices` → `take`  |

### Optimizer passes

1. **Predicate pushdown** (`src/optimizer/predicate_pushdown.rs`) — moves Filter nodes below Projection nodes so they run closer to the scan.
2. **Projection pushdown** (`src/optimizer/projection_pushdown.rs`) — walks the plan top-down tracking which columns are needed, then sets a projection on the Scan so unused columns are never read from disk.

---

## Quick start

```bash
# 1. Build
cargo build --release

# 2. Generate sample TPC-H data (scale factor 0.01, ~750 lineitem rows)
cargo run --bin gen_tpch

# 3. Launch the REPL with the sample fixture (auto-registered)
cargo run

# 4. Or register your own files
cargo run -- --csv orders=data/orders.csv --parquet lineitem=data/lineitem.parquet
```

Inside the REPL, type SQL ending with `;`. Multi-line queries are supported. Use `\q` or Ctrl-D to exit.

---

## Example session

```
KiranaDB  •  type SQL ending with ';', or \q to quit

kirana> SELECT * FROM sample;
+----+---------+-----+-------+
| id | name    | age | score |
+----+---------+-----+-------+
|  1 | Alice   |  30 |  95.5 |
|  2 | Bob     |  25 |  87.3 |
|  3 | Charlie |  35 |  91.0 |
|  4 | Diana   |  28 |  78.6 |
|  5 | Eve     |  32 |  88.9 |
+----+---------+-----+-------+
5 rows in 1.2ms

kirana> SELECT name, score
     -> FROM sample
     -> WHERE score < 90.0
     -> ORDER BY score ASC;
+-------+-------+
| name  | score |
+-------+-------+
| Diana |  78.6 |
| Bob   |  87.3 |
| Eve   |  88.9 |
+-------+-------+
3 rows in 0.4ms

kirana> SELECT l_returnflag, l_linestatus, COUNT(*), SUM(l_quantity)
     -> FROM lineitem
     -> GROUP BY l_returnflag, l_linestatus;
+--------------+--------------+----------+-----------------+
| l_returnflag | l_linestatus | COUNT(*) | SUM(l_quantity) |
+--------------+--------------+----------+-----------------+
| N            | O            |      300 |          7421.0 |
| A            | F            |      246 |          6088.0 |
| R            | F            |      204 |          4991.0 |
+--------------+--------------+----------+-----------------+
3 rows in 3.1ms
```

---

## Running tests

```bash
# All tests (~37 end-to-end)
cargo test

# A specific test
cargo test test_inner_join_produces_correct_columns
```

Tests live in `tests/sql_tests.rs` (15 SQL correctness tests) and `tests/tpch_tests.rs` (4 TPC-H correctness tests compared against SQLite).

---

## Benchmarks

Run the benchmarks with:

```bash
cargo run --bin gen_tpch   # generate data first if you haven't
cargo bench
```

HTML reports are written to `target/criterion/report/index.html`.

The benchmarks compare KiranaDB (reading from CSV each time) against SQLite (in-memory, data pre-loaded). The comparison makes the I/O and execution overhead visible. Numbers below are representative — run `cargo bench` on your machine for actuals.

| Query | KiranaDB (CSV) | SQLite (in-memory) |
|-------|----------------|--------------------|
| Q1 — GROUP BY aggregate over ~750 rows | ~3–6 ms | ~0.1–0.3 ms |
| Q6 — filter + SUM over arithmetic expr | ~1–3 ms | ~0.05–0.1 ms |

KiranaDB's overhead comes mostly from parsing the CSV on every query and the cost of building the Arrow schema. A Parquet source with a warm file handle would close the gap significantly.

---

## Project layout

```
kirana_db/
├── Cargo.toml
├── PROJECT.md                     # design spec and hard constraints
├── README.md                      # this file
├── benches/
│   └── tpch_bench.rs              # criterion benchmarks vs SQLite
├── data/
│   ├── sample.csv                 # 5-row toy fixture
│   ├── scores.csv                 # join fixture
│   └── tpch_sf001/
│       ├── lineitem.csv           # ~750 rows (generated by gen_tpch)
│       └── orders.csv             # ~150 rows
├── src/
│   ├── lib.rs
│   ├── main.rs                    # REPL + CLI entry point
│   ├── display.rs                 # ASCII table printer
│   ├── types.rs                   # DataType and Schema helpers
│   ├── bin/
│   │   └── gen_tpch.rs            # generates TPC-H sample data
│   ├── parser/
│   │   └── sql.rs                 # wraps sqlparser-rs
│   ├── logical/
│   │   ├── plan.rs                # LogicalPlan enum
│   │   ├── expr.rs                # Expr, AggregateExpr, SortExpr, JoinType
│   │   └── builder.rs             # AST → LogicalPlan
│   ├── optimizer/
│   │   ├── predicate_pushdown.rs
│   │   └── projection_pushdown.rs
│   ├── physical/
│   │   ├── plan.rs                # PhysicalPlan trait + BoxedIter
│   │   ├── planner.rs             # LogicalPlan → PhysicalPlan
│   │   ├── expr.rs                # expression evaluator (Expr + RecordBatch → ArrayRef)
│   │   ├── scan.rs                # CsvScanExec, ParquetScanExec
│   │   ├── filter.rs              # FilterExec
│   │   ├── project.rs             # ProjectionExec
│   │   ├── aggregate.rs           # HashAggregateExec
│   │   ├── join.rs                # HashJoinExec
│   │   └── sort.rs                # SortExec
│   ├── execution/
│   │   └── context.rs             # ExecutionContext (table registry + sql())
│   └── storage/
│       ├── csv.rs                 # CSV → RecordBatch iterator
│       └── parquet.rs             # Parquet → RecordBatch iterator with projection
└── tests/
    ├── sql_tests.rs               # end-to-end SQL correctness tests
    └── tpch_tests.rs              # TPC-H correctness vs SQLite
```

---

## What this is not

- **Not a production database.** No INSERT/UPDATE/DELETE, no WAL, no MVCC, no concurrent clients.
- **Not a wrapper.** This is not DataFusion or Polars with a thin layer on top. Every operator — scan, filter, projection, aggregation, join, sort — is written from scratch.
- **Not trying to beat DuckDB.** The goal is clarity of implementation. A reader should be able to trace a query from SQL string to result without encountering magic.
- **Not finished.** The stretch goals (two-phase aggregation, subqueries, cost-based join ordering, expression compilation) are deliberate non-features for now.

---

## Dependencies

| Crate | Role |
|-------|------|
| `arrow` | In-memory columnar format (`RecordBatch`, `ArrayRef`) |
| `parquet` | Parquet file reading |
| `sqlparser` | SQL string → AST |
| `csv` | CSV file reading |
| `anyhow` / `thiserror` | Error handling |
| `clap` | CLI argument parsing |
| `rustyline` | REPL line editing |
| `criterion` (dev) | Benchmarking framework |
| `rusqlite` (dev) | SQLite comparison target |

No query engine dependencies (`datafusion`, `polars`, `sqlx`) — those would defeat the purpose.
