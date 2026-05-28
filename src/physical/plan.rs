use anyhow::Result;
use arrow::record_batch::RecordBatch;

/// Convenience alias for the boxed iterator every operator returns.
pub type BoxedIter = Box<dyn Iterator<Item = Result<RecordBatch>>>;

/// A physical operator that produces a stream of [`RecordBatch`]es.
///
/// Each call to [`execute`] produces a fresh iterator; operators are
/// therefore reusable (though that path is not exercised yet).
pub trait PhysicalPlan {
    fn execute(&self) -> BoxedIter;
}
