use anyhow::{Result, bail};
use sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, JoinConstraint, JoinOperator, OrderByKind, Query, Select, SelectItem, SetExpr,
    Statement, TableFactor, Value,
};

use crate::logical::expr::{
    AggregateExpr, AggregateFunction, BinaryOp, Expr, JoinType, ScalarValue, SortExpr,
};
use crate::logical::plan::LogicalPlan;

/// Converts a parsed SQL [`Statement`] into a [`LogicalPlan`].
///
/// Supported: single-table `SELECT … FROM … WHERE … GROUP BY …`.
pub fn statement_to_logical_plan(stmt: &Statement) -> Result<LogicalPlan> {
    match stmt {
        Statement::Query(query) => query_to_plan(query),
        other => bail!("unsupported statement type: {other}"),
    }
}

fn query_to_plan(query: &Query) -> Result<LogicalPlan> {
    let mut plan = match query.body.as_ref() {
        SetExpr::Select(select) => select_to_plan(select)?,
        other => bail!("unsupported query body: {other}"),
    };

    if let Some(order_by) = &query.order_by {
        let sort_exprs = match &order_by.kind {
            OrderByKind::Expressions(exprs) => exprs
                .iter()
                .map(|oe| {
                    Ok(SortExpr {
                        expr: sql_expr_to_expr(&oe.expr)?,
                        asc: oe.options.asc.unwrap_or(true),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            OrderByKind::All(_) => bail!("ORDER BY ALL is not supported"),
        };
        if !sort_exprs.is_empty() {
            plan = LogicalPlan::Sort {
                exprs: sort_exprs,
                input: Box::new(plan),
            };
        }
    }

    Ok(plan)
}

fn select_to_plan(select: &Select) -> Result<LogicalPlan> {
    // --- FROM clause ---
    if select.from.len() != 1 {
        bail!(
            "expected exactly one table in FROM, got {}",
            select.from.len()
        );
    }
    let table_with_joins = &select.from[0];
    let left_name = match &table_with_joins.relation {
        TableFactor::Table { name, .. } => name.to_string(),
        other => bail!("unsupported table reference: {other}"),
    };

    let mut plan = LogicalPlan::Scan {
        table: left_name,
        projection: None,
    };

    for join in &table_with_joins.joins {
        let right_name = match &join.relation {
            TableFactor::Table { name, .. } => name.to_string(),
            other => bail!("unsupported join table reference: {other}"),
        };
        let right = LogicalPlan::Scan {
            table: right_name,
            projection: None,
        };
        let (join_type, constraint) = match &join.join_operator {
            JoinOperator::Inner(c) | JoinOperator::Join(c) => (JoinType::Inner, c),
            JoinOperator::LeftOuter(c) => (JoinType::Left, c),
            JoinOperator::RightOuter(c) => (JoinType::Right, c),
            other => bail!("unsupported join type: {other:?}"),
        };
        let on = match constraint {
            JoinConstraint::On(expr) => sql_expr_to_expr(expr)?,
            other => bail!("unsupported join constraint: {other:?}"),
        };
        plan = LogicalPlan::Join {
            join_type,
            left: Box::new(plan),
            right: Box::new(right),
            on,
        };
    }

    // --- WHERE clause → Filter ---
    if let Some(selection) = &select.selection {
        plan = LogicalPlan::Filter {
            predicate: sql_expr_to_expr(selection)?,
            input: Box::new(plan),
        };
    }

    // --- GROUP BY expressions ---
    let group_by_sql: Vec<&SqlExpr> = match &select.group_by {
        GroupByExpr::Expressions(exprs, _) => exprs.iter().collect(),
        GroupByExpr::All(_) => bail!("GROUP BY ALL is not supported"),
    };

    let has_aggregates = select.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
            is_aggregate_call(e)
        }
        _ => false,
    });

    if has_aggregates || !group_by_sql.is_empty() {
        // --- Aggregate path ---
        let group_exprs: Vec<Expr> = group_by_sql
            .iter()
            .map(|e| sql_expr_to_expr(e))
            .collect::<Result<_>>()?;

        let aggr_exprs: Vec<AggregateExpr> = select
            .projection
            .iter()
            .filter_map(|item| {
                let e = match item {
                    SelectItem::UnnamedExpr(e) => e,
                    SelectItem::ExprWithAlias { expr: e, .. } => e,
                    _ => return None,
                };
                if is_aggregate_call(e) {
                    Some(parse_aggr_expr(e))
                } else {
                    None
                }
            })
            .collect::<Result<_>>()?;

        return Ok(LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            input: Box::new(plan),
        });
    }

    // --- Plain SELECT (no aggregates, no GROUP BY) ---
    let is_wildcard =
        select.projection.len() == 1 && matches!(select.projection[0], SelectItem::Wildcard(_));

    if !is_wildcard {
        let exprs = select
            .projection
            .iter()
            .map(select_item_to_expr)
            .collect::<Result<Vec<_>>>()?;
        plan = LogicalPlan::Projection {
            exprs,
            input: Box::new(plan),
        };
    }

    Ok(plan)
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn is_aggregate_call(expr: &SqlExpr) -> bool {
    let SqlExpr::Function(f) = expr else {
        return false;
    };
    let name = f.name.to_string().to_uppercase();
    matches!(name.as_str(), "SUM" | "COUNT" | "AVG" | "MIN" | "MAX")
}

fn parse_aggr_expr(sql_expr: &SqlExpr) -> Result<AggregateExpr> {
    let SqlExpr::Function(f) = sql_expr else {
        bail!("expected an aggregate function call");
    };
    let func_name = f.name.to_string().to_uppercase();
    let func = match func_name.as_str() {
        "SUM" => AggregateFunction::Sum,
        "COUNT" => AggregateFunction::Count,
        "AVG" => AggregateFunction::Avg,
        "MIN" => AggregateFunction::Min,
        "MAX" => AggregateFunction::Max,
        other => bail!("unknown aggregate function: {other}"),
    };

    let arg = extract_function_arg(f)?;

    let arg_display = match &f.args {
        FunctionArguments::List(al) => al.args.first().map(|a| a.to_string()).unwrap_or_default(),
        _ => String::new(),
    };
    let name = format!("{func_name}({arg_display})");

    Ok(AggregateExpr {
        func,
        arg: Box::new(arg),
        name,
    })
}

fn extract_function_arg(f: &Function) -> Result<Expr> {
    match &f.args {
        FunctionArguments::List(al) => match al.args.first() {
            None => bail!("aggregate function requires an argument"),
            Some(FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) => {
                // COUNT(*): treat * as a constant 1 — never NULL, so every row is counted.
                Ok(Expr::Literal(ScalarValue::Int64(1)))
            }
            Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => sql_expr_to_expr(e),
            other => bail!("unsupported function argument: {other:?}"),
        },
        other => bail!("unsupported function argument style: {other}"),
    }
}

fn select_item_to_expr(item: &SelectItem) -> Result<Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) => sql_expr_to_expr(expr),
        SelectItem::ExprWithAlias { expr, .. } => sql_expr_to_expr(expr),
        other => bail!("unsupported SELECT item: {other}"),
    }
}

fn sql_expr_to_expr(expr: &SqlExpr) -> Result<Expr> {
    match expr {
        SqlExpr::Identifier(ident) => Ok(Expr::Column(ident.value.clone())),
        // table.column → strip the table qualifier, keep only the column name
        SqlExpr::CompoundIdentifier(parts) => {
            let col = parts
                .last()
                .ok_or_else(|| anyhow::anyhow!("empty identifier"))?
                .value
                .clone();
            Ok(Expr::Column(col))
        }
        SqlExpr::Value(v) => Ok(Expr::Literal(sql_value_to_scalar(&v.value)?)),
        SqlExpr::BinaryOp { left, op, right } => Ok(Expr::BinaryExpr {
            left: Box::new(sql_expr_to_expr(left)?),
            op: sql_binop_to_binop(op)?,
            right: Box::new(sql_expr_to_expr(right)?),
        }),
        SqlExpr::Nested(inner) => sql_expr_to_expr(inner),
        other => bail!("unsupported expression: {other}"),
    }
}

fn sql_value_to_scalar(value: &Value) -> Result<ScalarValue> {
    match value {
        Value::Number(n, _) => {
            if let Ok(i) = n.parse::<i64>() {
                return Ok(ScalarValue::Int64(i));
            }
            if let Ok(f) = n.parse::<f64>() {
                return Ok(ScalarValue::Float64(f));
            }
            bail!("cannot parse numeric literal: {n}")
        }
        Value::SingleQuotedString(s) => Ok(ScalarValue::Utf8(s.clone())),
        Value::Boolean(b) => Ok(ScalarValue::Boolean(*b)),
        other => bail!("unsupported literal value: {other}"),
    }
}

fn sql_binop_to_binop(op: &BinaryOperator) -> Result<BinaryOp> {
    match op {
        BinaryOperator::Eq => Ok(BinaryOp::Eq),
        BinaryOperator::NotEq => Ok(BinaryOp::NotEq),
        BinaryOperator::Lt => Ok(BinaryOp::Lt),
        BinaryOperator::LtEq => Ok(BinaryOp::LtEq),
        BinaryOperator::Gt => Ok(BinaryOp::Gt),
        BinaryOperator::GtEq => Ok(BinaryOp::GtEq),
        BinaryOperator::And => Ok(BinaryOp::And),
        BinaryOperator::Or => Ok(BinaryOp::Or),
        BinaryOperator::Plus => Ok(BinaryOp::Add),
        BinaryOperator::Minus => Ok(BinaryOp::Sub),
        BinaryOperator::Multiply => Ok(BinaryOp::Mul),
        BinaryOperator::Divide => Ok(BinaryOp::Div),
        other => bail!("unsupported operator: {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical::expr::{AggregateFunction, BinaryOp, Expr, ScalarValue};
    use crate::logical::plan::LogicalPlan;
    use crate::parser::sql::parse_sql;

    fn plan(sql: &str) -> LogicalPlan {
        let stmt = parse_sql(sql).expect("parse failed");
        statement_to_logical_plan(&stmt).expect("plan failed")
    }

    fn scan(table: &str) -> LogicalPlan {
        LogicalPlan::Scan {
            table: table.to_string(),
            projection: None,
        }
    }

    fn col(name: &str) -> Expr {
        Expr::Column(name.to_string())
    }

    #[test]
    fn test_select_star() {
        assert_eq!(plan("SELECT * FROM t"), scan("t"));
    }

    #[test]
    fn test_select_columns() {
        assert_eq!(
            plan("SELECT a, b FROM t"),
            LogicalPlan::Projection {
                exprs: vec![col("a"), col("b")],
                input: Box::new(scan("t")),
            }
        );
    }

    #[test]
    fn test_select_with_where() {
        assert_eq!(
            plan("SELECT a, b FROM t WHERE a > 5"),
            LogicalPlan::Projection {
                exprs: vec![col("a"), col("b")],
                input: Box::new(LogicalPlan::Filter {
                    predicate: Expr::BinaryExpr {
                        left: Box::new(col("a")),
                        op: BinaryOp::Gt,
                        right: Box::new(Expr::Literal(ScalarValue::Int64(5))),
                    },
                    input: Box::new(scan("t")),
                }),
            }
        );
    }

    #[test]
    fn test_compound_where() {
        assert_eq!(
            plan("SELECT a FROM t WHERE a > 5 AND b = 'hello'"),
            LogicalPlan::Projection {
                exprs: vec![col("a")],
                input: Box::new(LogicalPlan::Filter {
                    predicate: Expr::BinaryExpr {
                        left: Box::new(Expr::BinaryExpr {
                            left: Box::new(col("a")),
                            op: BinaryOp::Gt,
                            right: Box::new(Expr::Literal(ScalarValue::Int64(5))),
                        }),
                        op: BinaryOp::And,
                        right: Box::new(Expr::BinaryExpr {
                            left: Box::new(col("b")),
                            op: BinaryOp::Eq,
                            right: Box::new(Expr::Literal(ScalarValue::Utf8("hello".to_string()))),
                        }),
                    },
                    input: Box::new(scan("t")),
                }),
            }
        );
    }

    #[test]
    fn test_aggregate_no_group_by() {
        let got = plan("SELECT COUNT(*) FROM t");
        assert!(
            matches!(
                got,
                LogicalPlan::Aggregate {
                    ref group_exprs,
                    ref aggr_exprs,
                    ..
                } if group_exprs.is_empty()
                    && aggr_exprs.len() == 1
                    && aggr_exprs[0].func == AggregateFunction::Count
            ),
            "unexpected plan: {got:?}"
        );
    }

    #[test]
    fn test_aggregate_with_group_by() {
        let got = plan("SELECT region, SUM(sales) FROM t GROUP BY region");
        assert!(
            matches!(
                got,
                LogicalPlan::Aggregate {
                    ref group_exprs,
                    ref aggr_exprs,
                    ..
                } if group_exprs == &vec![col("region")]
                    && aggr_exprs.len() == 1
                    && aggr_exprs[0].func == AggregateFunction::Sum
            ),
            "unexpected plan: {got:?}"
        );
    }
}
