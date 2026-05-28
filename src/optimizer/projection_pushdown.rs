use std::collections::HashSet;

use crate::logical::expr::{AggregateExpr, Expr, SortExpr};
use crate::logical::plan::LogicalPlan;

/// Annotate every `Scan` node with the set of columns it actually needs to
/// produce, so the physical executor can skip unreferenced columns at read time.
///
/// Algorithm: walk top-down carrying the set of columns required by the current
/// node's parent, then merge in whatever additional columns each node itself
/// needs (filter predicates, group-by keys, etc.) before descending.
pub fn push_projections(plan: LogicalPlan) -> LogicalPlan {
    // At the root we have no externally imposed requirements — collect everything.
    let required = collect_all_columns(&plan);
    push_down(plan, &required)
}

// ── Top-down rewrite ──────────────────────────────────────────────────────────

fn push_down(plan: LogicalPlan, required: &HashSet<String>) -> LogicalPlan {
    match plan {
        LogicalPlan::Scan { table, .. } => {
            // Inject the required column set.  Unknown names are harmlessly
            // ignored by the physical scan executors.
            let projection = if required.is_empty() {
                None
            } else {
                let mut cols: Vec<String> = required.iter().cloned().collect();
                cols.sort(); // deterministic order for tests
                Some(cols)
            };
            LogicalPlan::Scan { table, projection }
        }

        LogicalPlan::Filter { predicate, input } => {
            // The child must also supply the columns used in the predicate.
            let mut child_required = required.clone();
            collect_expr(&predicate, &mut child_required);
            LogicalPlan::Filter {
                predicate,
                input: Box::new(push_down(*input, &child_required)),
            }
        }

        LogicalPlan::Projection { exprs, input } => {
            // The child only needs the columns referenced by our expressions,
            // not the full `required` set (which is for the parent of Projection).
            let mut child_required = HashSet::new();
            for e in &exprs {
                collect_expr(e, &mut child_required);
            }
            LogicalPlan::Projection {
                exprs,
                input: Box::new(push_down(*input, &child_required)),
            }
        }

        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            input,
        } => {
            let mut child_required = HashSet::new();
            for e in &group_exprs {
                collect_expr(e, &mut child_required);
            }
            for ae in &aggr_exprs {
                collect_aggr_expr(ae, &mut child_required);
            }
            LogicalPlan::Aggregate {
                group_exprs,
                aggr_exprs,
                input: Box::new(push_down(*input, &child_required)),
            }
        }

        LogicalPlan::Join {
            join_type,
            left,
            right,
            on,
        } => {
            // Both children must produce whatever `required` demands plus the
            // join key columns.  Unknown names on each side are ignored by the
            // physical executor, so it is safe to forward the full union.
            let mut child_required = required.clone();
            collect_expr(&on, &mut child_required);
            LogicalPlan::Join {
                join_type,
                left: Box::new(push_down(*left, &child_required)),
                right: Box::new(push_down(*right, &child_required)),
                on,
            }
        }

        LogicalPlan::Sort { exprs, input } => {
            // Sort keys must be available from the child.
            let mut child_required = required.clone();
            for se in &exprs {
                collect_sort_expr(se, &mut child_required);
            }
            LogicalPlan::Sort {
                exprs,
                input: Box::new(push_down(*input, &child_required)),
            }
        }
    }
}

// ── Column collection helpers ─────────────────────────────────────────────────

fn collect_all_columns(plan: &LogicalPlan) -> HashSet<String> {
    let mut cols = HashSet::new();
    collect_plan(plan, &mut cols);
    cols
}

fn collect_plan(plan: &LogicalPlan, out: &mut HashSet<String>) {
    match plan {
        LogicalPlan::Scan { .. } => {}
        LogicalPlan::Filter { predicate, input } => {
            collect_expr(predicate, out);
            collect_plan(input, out);
        }
        LogicalPlan::Projection { exprs, input } => {
            for e in exprs {
                collect_expr(e, out);
            }
            collect_plan(input, out);
        }
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            input,
        } => {
            for e in group_exprs {
                collect_expr(e, out);
            }
            for ae in aggr_exprs {
                collect_aggr_expr(ae, out);
            }
            collect_plan(input, out);
        }
        LogicalPlan::Join {
            left, right, on, ..
        } => {
            collect_expr(on, out);
            collect_plan(left, out);
            collect_plan(right, out);
        }
        LogicalPlan::Sort { exprs, input } => {
            for se in exprs {
                collect_sort_expr(se, out);
            }
            collect_plan(input, out);
        }
    }
}

fn collect_expr(expr: &Expr, out: &mut HashSet<String>) {
    match expr {
        Expr::Column(name) => {
            out.insert(name.clone());
        }
        Expr::Literal(_) => {}
        Expr::BinaryExpr { left, right, .. } => {
            collect_expr(left, out);
            collect_expr(right, out);
        }
    }
}

fn collect_aggr_expr(ae: &AggregateExpr, out: &mut HashSet<String>) {
    collect_expr(&ae.arg, out);
}

fn collect_sort_expr(se: &SortExpr, out: &mut HashSet<String>) {
    collect_expr(&se.expr, out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical::expr::{BinaryOp, Expr, ScalarValue};

    fn col(name: &str) -> Expr {
        Expr::Column(name.to_string())
    }

    fn scan(table: &str) -> LogicalPlan {
        LogicalPlan::Scan {
            table: table.to_string(),
            projection: None,
        }
    }

    #[test]
    fn test_projection_pushdown_select_columns() {
        // SELECT a, b FROM t  →  Scan should request only {a, b}
        let plan = LogicalPlan::Projection {
            exprs: vec![col("a"), col("b")],
            input: Box::new(scan("t")),
        };
        let after = push_projections(plan);
        let LogicalPlan::Projection { input, .. } = after else {
            panic!("expected Projection at root");
        };
        let LogicalPlan::Scan { projection, .. } = *input else {
            panic!("expected Scan as child");
        };
        let proj = projection.expect("scan should have projection");
        assert!(proj.contains(&"a".to_string()));
        assert!(proj.contains(&"b".to_string()));
        assert!(!proj.contains(&"c".to_string()));
    }

    #[test]
    fn test_filter_columns_included() {
        // SELECT a FROM t WHERE b > 5
        // Scan must produce both a (for select) and b (for filter)
        let plan = LogicalPlan::Projection {
            exprs: vec![col("a")],
            input: Box::new(LogicalPlan::Filter {
                predicate: Expr::BinaryExpr {
                    left: Box::new(col("b")),
                    op: BinaryOp::Gt,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(5))),
                },
                input: Box::new(scan("t")),
            }),
        };
        let after = push_projections(plan);
        // Drill down to the Scan
        let scan_node = match after {
            LogicalPlan::Projection { input, .. } => match *input {
                LogicalPlan::Filter { input, .. } => *input,
                other => panic!("expected Filter, got {other:?}"),
            },
            other => panic!("expected Projection, got {other:?}"),
        };
        let LogicalPlan::Scan { projection, .. } = scan_node else {
            panic!("expected Scan");
        };
        let proj = projection.expect("scan should have projection");
        assert!(proj.contains(&"a".to_string()));
        assert!(proj.contains(&"b".to_string()));
    }
}
