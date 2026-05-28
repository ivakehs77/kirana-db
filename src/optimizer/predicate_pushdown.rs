use crate::logical::plan::LogicalPlan;

/// Push `Filter` nodes down past `Projection` nodes.
///
/// Moving a filter below a projection is safe when the filter predicate only
/// references columns that come from the scan, not computed aliases — which is
/// always the case for our WHERE clause handling today.  After the rewrite,
/// fewer rows flow through the projection, reducing work.
pub fn push_predicates(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        // The key rewrite: Filter → Projection → input
        //              becomes Projection → Filter → input
        LogicalPlan::Filter { predicate, input } => {
            let input = push_predicates(*input);
            match input {
                LogicalPlan::Projection { exprs, input } => LogicalPlan::Projection {
                    exprs,
                    input: Box::new(LogicalPlan::Filter { predicate, input }),
                },
                other => LogicalPlan::Filter {
                    predicate,
                    input: Box::new(other),
                },
            }
        }
        // Recurse into all other plan nodes
        LogicalPlan::Projection { exprs, input } => LogicalPlan::Projection {
            exprs,
            input: Box::new(push_predicates(*input)),
        },
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            input,
        } => LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            input: Box::new(push_predicates(*input)),
        },
        LogicalPlan::Join {
            join_type,
            left,
            right,
            on,
        } => LogicalPlan::Join {
            join_type,
            left: Box::new(push_predicates(*left)),
            right: Box::new(push_predicates(*right)),
            on,
        },
        LogicalPlan::Sort { exprs, input } => LogicalPlan::Sort {
            exprs,
            input: Box::new(push_predicates(*input)),
        },
        leaf @ LogicalPlan::Scan { .. } => leaf,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical::expr::{BinaryOp, Expr, ScalarValue};

    fn col(name: &str) -> Expr {
        Expr::Column(name.to_string())
    }

    fn gt_5(name: &str) -> Expr {
        Expr::BinaryExpr {
            left: Box::new(col(name)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(5))),
        }
    }

    fn scan(table: &str) -> LogicalPlan {
        LogicalPlan::Scan {
            table: table.to_string(),
            projection: None,
        }
    }

    #[test]
    fn test_filter_pushed_below_projection() {
        // Filter { Projection { Scan } }  →  Projection { Filter { Scan } }
        let before = LogicalPlan::Filter {
            predicate: gt_5("a"),
            input: Box::new(LogicalPlan::Projection {
                exprs: vec![col("a"), col("b")],
                input: Box::new(scan("t")),
            }),
        };
        let after = push_predicates(before);
        assert!(
            matches!(
                &after,
                LogicalPlan::Projection {
                    input,
                    ..
                } if matches!(input.as_ref(), LogicalPlan::Filter { .. })
            ),
            "expected Projection → Filter, got {after:?}"
        );
    }

    #[test]
    fn test_filter_on_scan_unchanged() {
        // Filter directly over Scan should not be reordered
        let plan = LogicalPlan::Filter {
            predicate: gt_5("a"),
            input: Box::new(scan("t")),
        };
        let after = push_predicates(plan);
        assert!(matches!(
            &after,
            LogicalPlan::Filter {
                input,
                ..
            } if matches!(input.as_ref(), LogicalPlan::Scan { .. })
        ));
    }
}
