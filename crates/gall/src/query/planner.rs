use super::{QueryCost, QueryPlan, QueryPlanCandidate, QueryStrategy};
use crate::indexing::IndexStats;

/// Explains how a query would execute without actually running it.
pub fn explain_scan(doc_count: usize) -> QueryPlan {
    QueryPlan {
        strategy: QueryStrategy::FullScan,
        estimated_docs: Some(doc_count),
        index_name: None,
        cost: if doc_count > 1000 {
            QueryCost::High
        } else if doc_count > 100 {
            QueryCost::Medium
        } else {
            QueryCost::Low
        },
        filters_applied: 0,
        estimated_cost: doc_count as f64,
        estimated_rows_examined: doc_count,
        estimated_rows_returned: doc_count,
        explanation: format!("Full table scan over {} documents", doc_count),
        candidates: Vec::new(),
    }
}

pub fn explain_index(index_name: &str, candidate_count: usize) -> QueryPlan {
    QueryPlan {
        strategy: QueryStrategy::IndexScan,
        estimated_docs: Some(candidate_count),
        index_name: Some(index_name.to_string()),
        cost: QueryCost::Low,
        filters_applied: 0,
        estimated_cost: candidate_count as f64,
        estimated_rows_examined: candidate_count,
        estimated_rows_returned: candidate_count,
        explanation: format!(
            "Index scan on '{}' returning {} candidates",
            index_name, candidate_count
        ),
        candidates: Vec::new(),
    }
}

pub fn explain_seek(index_name: &str, candidate_count: usize) -> QueryPlan {
    QueryPlan {
        strategy: QueryStrategy::IndexSeek,
        estimated_docs: Some(candidate_count),
        index_name: Some(index_name.to_string()),
        cost: QueryCost::Low,
        filters_applied: 1,
        estimated_cost: 1.0 + candidate_count as f64,
        estimated_rows_examined: candidate_count,
        estimated_rows_returned: candidate_count,
        explanation: format!(
            "Index seek on '{}' returning {} candidates",
            index_name, candidate_count
        ),
        candidates: Vec::new(),
    }
}

pub fn explain_range(index_name: &str, candidate_count: usize) -> QueryPlan {
    QueryPlan {
        strategy: QueryStrategy::IndexRangeScan,
        estimated_docs: Some(candidate_count),
        index_name: Some(index_name.to_string()),
        cost: if candidate_count > 100 {
            QueryCost::Medium
        } else {
            QueryCost::Low
        },
        filters_applied: 1,
        estimated_cost: candidate_count as f64,
        estimated_rows_examined: candidate_count,
        estimated_rows_returned: candidate_count,
        explanation: format!(
            "Index range scan on '{}' returning {} candidates",
            index_name, candidate_count
        ),
        candidates: Vec::new(),
    }
}

pub fn explain_text_search(index_name: &str, candidate_count: usize) -> QueryPlan {
    QueryPlan {
        strategy: QueryStrategy::TextSearch,
        estimated_docs: Some(candidate_count),
        index_name: Some(index_name.to_string()),
        cost: if candidate_count > 100 {
            QueryCost::Medium
        } else {
            QueryCost::Low
        },
        filters_applied: 1,
        estimated_cost: candidate_count as f64 * 1.5,
        estimated_rows_examined: candidate_count,
        estimated_rows_returned: candidate_count,
        explanation: format!(
            "Text search on '{}' returning {} candidates",
            index_name, candidate_count
        ),
        candidates: Vec::new(),
    }
}

pub fn explain_merge(index_names: &[String], candidate_count: usize) -> QueryPlan {
    QueryPlan {
        strategy: QueryStrategy::IndexMerge,
        index_name: Some(index_names.join(" ∩ ")),
        estimated_docs: Some(candidate_count),
        cost: if candidate_count > 1000 {
            QueryCost::High
        } else if candidate_count > 100 {
            QueryCost::Medium
        } else {
            QueryCost::Low
        },
        filters_applied: index_names.len(),
        estimated_cost: candidate_count as f64,
        estimated_rows_examined: candidate_count,
        estimated_rows_returned: candidate_count,
        explanation: format!(
            "Index merge across [{}] returning {} candidates",
            index_names.join(", "),
            candidate_count
        ),
        candidates: Vec::new(),
    }
}

/// Cost-based query planner that evaluates candidate plans and picks the cheapest.
pub struct DefaultQueryPlanner;

impl DefaultQueryPlanner {
    /// Given a list of index stats and the total doc count, enumerate candidate
    /// plans and pick the cheapest.
    pub fn plan(
        indexes: &[(String, IndexStats)],
        total_docs: usize,
        op_index_name: Option<&str>,
        op_type: &str, // "eq", "range", "gt", "lt", "gte", "lte", "between", "contains", "scan"
    ) -> QueryPlan {
        Self::plan_with_hint(indexes, total_docs, op_index_name, op_type, None)
    }

    /// Like [`plan`](Self::plan) but accepts an optional index hint that
    /// overrides cost-based selection.
    pub fn plan_with_hint(
        indexes: &[(String, IndexStats)],
        total_docs: usize,
        op_index_name: Option<&str>,
        op_type: &str,
        hint: Option<&str>,
    ) -> QueryPlan {
        if op_type == "scan" || op_index_name.is_none() {
            return explain_scan(total_docs);
        }

        let target_name = op_index_name.unwrap();

        let mut candidates: Vec<QueryPlanCandidate> = Vec::new();

        // Always include a full-scan candidate.
        candidates.push(QueryPlanCandidate {
            index_name: "_full_scan_".to_string(),
            strategy: QueryStrategy::FullScan,
            estimated_cost: total_docs as f64,
            selected: false,
        });

        // Build a candidate for each matching index.
        for (name, stats) in indexes {
            if name != target_name {
                continue;
            }

            let selectivity = if stats.selectivity > 0.0 {
                stats.selectivity
            } else {
                1.0
            };

            let (strategy, cost) = match op_type {
                "eq" => {
                    // High selectivity means more unique values -> fewer candidates per value.
                    let estimated = if selectivity > 0.0 {
                        (1.0 / selectivity).max(1.0)
                    } else {
                        total_docs as f64
                    };
                    (QueryStrategy::IndexSeek, estimated)
                }
                "range" | "gt" | "lt" | "gte" | "lte" | "between" => {
                    // Range scans touch a fraction of the index.
                    let fraction = 1.0 - selectivity;
                    let estimated = (fraction * total_docs as f64).max(1.0);
                    (QueryStrategy::IndexRangeScan, estimated)
                }
                "contains" => {
                    // Text search is moderately expensive.
                    let estimated = total_docs as f64 * 0.5;
                    (QueryStrategy::TextSearch, estimated)
                }
                _ => (QueryStrategy::FullScan, total_docs as f64),
            };

            candidates.push(QueryPlanCandidate {
                index_name: name.clone(),
                strategy,
                estimated_cost: cost,
                selected: false,
            });
        }

        // If a hint is provided, prefer the hinted index if it exists.
        let mut best_idx = 0;
        let mut hint_used = false;
        if let Some(h) = hint {
            if let Some(pos) = candidates.iter().position(|c| c.index_name == h) {
                best_idx = pos;
                hint_used = true;
            }
        }

        if !hint_used {
            // Select the cheapest candidate. When costs are tied, prefer
            // indexed strategies over full scans.
            let mut best_cost = f64::MAX;
            for (i, c) in candidates.iter().enumerate() {
                let prefer = c.estimated_cost < best_cost
                    || (c.estimated_cost == best_cost && c.strategy != QueryStrategy::FullScan);
                if prefer {
                    best_cost = c.estimated_cost;
                    best_idx = i;
                }
            }
        }
        candidates[best_idx].selected = true;

        let best = &candidates[best_idx];
        let estimated_rows = best.estimated_cost as usize;

        let cost_level = if estimated_rows > 1000 {
            QueryCost::High
        } else if estimated_rows > 100 {
            QueryCost::Medium
        } else {
            QueryCost::Low
        };

        let explanation = if best.strategy == QueryStrategy::FullScan {
            format!(
                "Full table scan over {} documents (no suitable index found)",
                total_docs
            )
        } else {
            let suffix = if hint_used { " (hint override)" } else { "" };
            format!(
                "Using index '{}' with {} strategy, estimated cost {:.2}, examining ~{} rows{}",
                best.index_name,
                match best.strategy {
                    QueryStrategy::IndexSeek => "seek",
                    QueryStrategy::IndexRangeScan => "range scan",
                    QueryStrategy::TextSearch => "text search",
                    QueryStrategy::IndexMerge => "merge",
                    _ => "scan",
                },
                best.estimated_cost,
                estimated_rows,
                suffix,
            )
        };

        QueryPlan {
            strategy: best.strategy,
            index_name: if best.strategy == QueryStrategy::FullScan {
                None
            } else {
                Some(best.index_name.clone())
            },
            estimated_docs: Some(estimated_rows),
            cost: cost_level,
            filters_applied: if best.strategy == QueryStrategy::FullScan {
                0
            } else {
                1
            },
            estimated_cost: best.estimated_cost,
            estimated_rows_examined: estimated_rows,
            estimated_rows_returned: estimated_rows,
            explanation,
            candidates,
        }
    }
}
