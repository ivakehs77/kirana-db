use crate::logical::expr::{AggregateExpr, Expr, JoinType, SortExpr};

/// A node in the logical query plan tree.
///
/// Trees are built bottom-up: `Scan` is always the leaf.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalPlan {
    /// Read a table.  `projection: None` means all columns.
    Scan {
        table: String,
        projection: Option<Vec<String>>,
    },
    /// Keep only rows where `predicate` evaluates to true.
    Filter {
        predicate: Expr,
        input: Box<LogicalPlan>,
    },
    /// Compute and emit only the listed expressions.
    Projection {
        exprs: Vec<Expr>,
        input: Box<LogicalPlan>,
    },
    /// Group rows by `group_exprs` and compute `aggr_exprs` over each group.
    ///
    /// Output columns: group columns first, then aggregate results.
    /// An empty `group_exprs` means the whole table is one group.
    Aggregate {
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        input: Box<LogicalPlan>,
    },
    /// Hash join between two inputs.
    Join {
        join_type: JoinType,
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        /// Equi-join condition expressed as a binary expression over columns from both sides.
        on: Expr,
    },
    /// Sort the input by `exprs`.
    Sort {
        exprs: Vec<SortExpr>,
        input: Box<LogicalPlan>,
    },
}
