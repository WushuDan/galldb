pub mod builder;
pub mod planner;
pub mod scan;

/// Describes how a query was (or would be) executed.
#[derive(Debug, Clone)]
pub struct QueryPlan {
    pub strategy: QueryStrategy,
    pub index_name: Option<String>,
    pub estimated_docs: Option<usize>,
    pub cost: QueryCost,
    pub filters_applied: usize,
    /// Numeric cost estimate based on selectivity and total docs.
    pub estimated_cost: f64,
    /// Estimated number of rows the engine will examine.
    pub estimated_rows_examined: usize,
    /// Estimated number of rows the query will return.
    pub estimated_rows_returned: usize,
    /// Human-readable explanation of how the planner chose this plan.
    pub explanation: String,
    /// All candidate plans the planner evaluated.
    pub candidates: Vec<QueryPlanCandidate>,
}

/// A candidate plan considered by the query planner.
#[derive(Debug, Clone)]
pub struct QueryPlanCandidate {
    pub index_name: String,
    pub strategy: QueryStrategy,
    pub estimated_cost: f64,
    pub selected: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryStrategy {
    FullScan,
    IndexScan,
    IndexSeek,
    IndexRangeScan,
    TextSearch,
    CompositeSeek,
    IndexMerge,
}

/// Relative cost estimate for a query plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryCost {
    Low,
    Medium,
    High,
}
