pub mod predicate_pushdown;
pub mod projection_pushdown;

use crate::logical::plan::LogicalPlan;

/// Run all optimizer passes over the logical plan and return the rewritten plan.
///
/// Pass order matters: predicate pushdown first so filters land close to the
/// scan, then projection pushdown so the scan only reads the columns those
/// filters and projections actually need.
pub fn optimize(plan: LogicalPlan) -> LogicalPlan {
    let plan = predicate_pushdown::push_predicates(plan);
    projection_pushdown::push_projections(plan)
}
