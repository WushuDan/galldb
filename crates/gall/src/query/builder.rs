use crate::error::Result;
use crate::model::Nut;
use crate::query::planner;
use crate::query::QueryPlan;
use crate::tree::Tree;
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::any::Any;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::hash::Hash;

type FilterFn<T> = Box<dyn Fn(&T) -> bool>;
type SorterFn<T> = Box<dyn Fn(&T, &T) -> Ordering>;
type NutFilterFn<T> = Box<dyn Fn(&Nut<T>) -> bool>;

enum IndexOp {
    Eq {
        index_name: String,
        value: Box<dyn Any + Send + Sync>,
    },
    Range {
        index_name: String,
        from: Box<dyn Any + Send + Sync>,
        to: Box<dyn Any + Send + Sync>,
    },
    Gt {
        index_name: String,
        value: Box<dyn Any + Send + Sync>,
    },
    Lt {
        index_name: String,
        value: Box<dyn Any + Send + Sync>,
    },
    Gte {
        index_name: String,
        value: Box<dyn Any + Send + Sync>,
    },
    Lte {
        index_name: String,
        value: Box<dyn Any + Send + Sync>,
    },
    Between {
        index_name: String,
        from: Box<dyn Any + Send + Sync>,
        to: Box<dyn Any + Send + Sync>,
    },
    Contains {
        index_name: String,
        value: Box<dyn Any + Send + Sync>,
    },
}

impl IndexOp {
    fn index_name(&self) -> &str {
        match self {
            IndexOp::Eq { index_name, .. }
            | IndexOp::Range { index_name, .. }
            | IndexOp::Gt { index_name, .. }
            | IndexOp::Lt { index_name, .. }
            | IndexOp::Gte { index_name, .. }
            | IndexOp::Lte { index_name, .. }
            | IndexOp::Between { index_name, .. }
            | IndexOp::Contains { index_name, .. } => index_name,
        }
    }

    fn op_type(&self) -> &'static str {
        match self {
            IndexOp::Eq { .. } => "eq",
            IndexOp::Range { .. } => "range",
            IndexOp::Gt { .. } => "gt",
            IndexOp::Lt { .. } => "lt",
            IndexOp::Gte { .. } => "gte",
            IndexOp::Lte { .. } => "lte",
            IndexOp::Between { .. } => "between",
            IndexOp::Contains { .. } => "contains",
        }
    }
}

/// Fluent query builder returned by `Tree::query()`.
pub struct QueryBuilder<'a, T> {
    tree: &'a Tree<T>,
    index_ops: Vec<IndexOp>,
    index_hint: Option<String>,
    filters: Vec<FilterFn<T>>,
    nut_filters: Vec<NutFilterFn<T>>,
    sorter: Option<SorterFn<T>>,
    skip_n: usize,
    take_n: Option<usize>,
}

impl<'a, T> QueryBuilder<'a, T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub(crate) fn new(tree: &'a Tree<T>) -> Self {
        Self {
            tree,
            index_ops: Vec::new(),
            index_hint: None,
            filters: Vec::new(),
            nut_filters: Vec::new(),
            sorter: None,
            skip_n: 0,
            take_n: None,
        }
    }

    /// Seek documents where the named index equals `value`.
    pub fn where_eq<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        value: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Eq {
            index_name: index_name.into(),
            value: Box::new(value),
        });
        self
    }

    /// Seek documents where the named index value falls within `[from, to]`.
    pub fn where_range<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        from: V,
        to: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Range {
            index_name: index_name.into(),
            from: Box::new(from),
            to: Box::new(to),
        });
        self
    }

    /// Seek documents where the named index value is greater than `value`.
    pub fn where_gt<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        value: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Gt {
            index_name: index_name.into(),
            value: Box::new(value),
        });
        self
    }

    /// Seek documents where the named index value is less than `value`.
    pub fn where_lt<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        value: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Lt {
            index_name: index_name.into(),
            value: Box::new(value),
        });
        self
    }

    /// Seek documents where the named index value is greater than or equal to `value`.
    pub fn where_gte<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        value: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Gte {
            index_name: index_name.into(),
            value: Box::new(value),
        });
        self
    }

    /// Seek documents where the named index value is less than or equal to `value`.
    pub fn where_lte<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        value: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Lte {
            index_name: index_name.into(),
            value: Box::new(value),
        });
        self
    }

    /// Seek documents where the named index value falls within `[from, to]` (inclusive).
    pub fn where_between<V: Any + Send + Sync + 'static>(
        mut self,
        index_name: impl Into<String>,
        from: V,
        to: V,
    ) -> Self {
        self.index_ops.push(IndexOp::Between {
            index_name: index_name.into(),
            from: Box::new(from),
            to: Box::new(to),
        });
        self
    }

    /// Seek documents where the named text index contains all tokens from `text`.
    pub fn where_contains(
        mut self,
        index_name: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        let s: String = text.into();
        self.index_ops.push(IndexOp::Contains {
            index_name: index_name.into(),
            value: Box::new(s),
        });
        self
    }

    /// Filter on Nut envelope fields (timestamp, version, expires_at, origin_node_id).
    pub fn where_nut(mut self, predicate: impl Fn(&Nut<T>) -> bool + 'static) -> Self {
        self.nut_filters.push(Box::new(predicate));
        self
    }

    /// Filter to documents stashed after the given timestamp.
    pub fn where_after(mut self, timestamp: DateTime<Utc>) -> Self {
        self.nut_filters
            .push(Box::new(move |nut| nut.timestamp > timestamp));
        self
    }

    /// Filter to documents stashed before the given timestamp.
    pub fn where_before(mut self, timestamp: DateTime<Utc>) -> Self {
        self.nut_filters
            .push(Box::new(move |nut| nut.timestamp < timestamp));
        self
    }

    /// Filter to documents stashed between start and end (inclusive).
    pub fn where_between_timestamps(mut self, start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        self.nut_filters.push(Box::new(move |nut| {
            nut.timestamp >= start && nut.timestamp <= end
        }));
        self
    }

    /// Filter to documents originating from a specific sync node.
    pub fn where_from_node(mut self, node_id: impl Into<String>) -> Self {
        let node_id = node_id.into();
        self.nut_filters.push(Box::new(move |nut| {
            nut.origin_node_id.as_deref() == Some(&node_id)
        }));
        self
    }

    /// Filter to documents with a specific version number.
    pub fn where_version(mut self, version: u32) -> Self {
        self.nut_filters
            .push(Box::new(move |nut| nut.version == version));
        self
    }

    /// Hint the query planner to prefer a specific index.
    pub fn use_index(mut self, name: impl Into<String>) -> Self {
        self.index_hint = Some(name.into());
        self
    }

    /// Add a post-filter predicate applied after index resolution.
    pub fn filter(mut self, f: impl Fn(&T) -> bool + 'static) -> Self {
        self.filters.push(Box::new(f));
        self
    }

    /// Alias for [`filter`](Self::filter) — filter by a typed predicate.
    pub fn where_field(self, predicate: impl Fn(&T) -> bool + 'static) -> Self {
        self.filter(predicate)
    }

    /// Order results ascending by a comparable field.
    pub fn order_by_field<V: Ord + 'static>(self, extractor: impl Fn(&T) -> V + 'static) -> Self {
        self.order_by(move |a, b| extractor(a).cmp(&extractor(b)))
    }

    /// Order results descending by a comparable field.
    pub fn order_by_desc<V: Ord + 'static>(self, extractor: impl Fn(&T) -> V + 'static) -> Self {
        self.order_by(move |a, b| extractor(b).cmp(&extractor(a)))
    }

    pub fn order_by(mut self, f: impl Fn(&T, &T) -> Ordering + 'static) -> Self {
        self.sorter = Some(Box::new(f));
        self
    }

    pub fn skip(mut self, n: usize) -> Self {
        self.skip_n = n;
        self
    }

    pub fn take(mut self, n: usize) -> Self {
        self.take_n = Some(n);
        self
    }

    /// Explain how this query would execute without running it.
    pub fn explain(&self) -> Result<QueryPlan> {
        let total_docs = self.tree.list_ids()?.len();
        let index_stats = self.tree.collect_index_stats();
        let hint = self.index_hint.as_deref();

        match self.index_ops.len() {
            0 => Ok(planner::DefaultQueryPlanner::plan(
                &index_stats,
                total_docs,
                None,
                "scan",
            )),
            1 => {
                let op = &self.index_ops[0];
                let mut plan = planner::DefaultQueryPlanner::plan_with_hint(
                    &index_stats,
                    total_docs,
                    Some(op.index_name()),
                    op.op_type(),
                    hint,
                );
                if let Some(ids) = self.resolve_single_op_ids(op) {
                    plan.estimated_docs = Some(ids.len());
                    plan.estimated_rows_returned = ids.len();
                }
                Ok(plan)
            }
            _ => {
                // Multi-op: resolve each op's IDs to build an IndexMerge plan.
                let mut index_names = Vec::new();
                let mut sets: Vec<HashSet<String>> = Vec::new();
                let mut any_missing = false;

                for op in &self.index_ops {
                    index_names.push(op.index_name().to_string());
                    match self.resolve_single_op_ids(op) {
                        Some(ids) => sets.push(ids.into_iter().collect()),
                        None => {
                            any_missing = true;
                            break;
                        }
                    }
                }

                if any_missing || sets.is_empty() {
                    // Fall back to full scan if any index is missing.
                    Ok(planner::DefaultQueryPlanner::plan(
                        &index_stats,
                        total_docs,
                        None,
                        "scan",
                    ))
                } else {
                    let mut result = sets.remove(0);
                    for set in sets {
                        result = result.intersection(&set).cloned().collect();
                    }
                    Ok(planner::explain_merge(&index_names, result.len()))
                }
            }
        }
    }

    /// Returns the first matching result, or `None` if no matches.
    pub fn first(self) -> Result<Option<T>> {
        Ok(self.take(1).execute()?.into_iter().next())
    }

    /// Execute the query and return matching documents.
    pub fn execute(self) -> Result<Vec<T>> {
        let items = self.resolve_candidates()?;

        // Apply post-filters.
        let mut results: Vec<T> = items
            .into_iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
            .collect();

        // Sort.
        if let Some(sorter) = &self.sorter {
            results.sort_by(|a, b| sorter(a, b));
        }

        // Skip/take.
        let results: Vec<T> = results.into_iter().skip(self.skip_n).collect();
        let results = match self.take_n {
            Some(n) => results.into_iter().take(n).collect(),
            None => results,
        };

        Ok(results)
    }

    /// Count matching documents without materializing the full result set.
    ///
    /// When no typed or nut filters are present, returns the count directly
    /// from the index without deserializing any documents.
    pub fn count(self) -> Result<usize> {
        if self.filters.is_empty() && self.nut_filters.is_empty() {
            let ids = self.resolve_candidate_ids()?;
            return Ok(ids.len());
        }
        let items = self.resolve_candidates()?;
        let count = items
            .into_iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
            .count();
        Ok(count)
    }

    /// Execute the query, removing duplicates by a key extracted from each document.
    pub fn distinct_by<K>(self, key_fn: impl Fn(&T) -> K) -> Result<Vec<T>>
    where
        K: Eq + Hash,
    {
        let items = self.resolve_candidates()?;
        let mut seen = HashSet::new();
        let mut results: Vec<T> = items
            .into_iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
            .filter(|doc| {
                let k = key_fn(doc);
                seen.insert(k)
            })
            .collect();

        if let Some(sorter) = &self.sorter {
            results.sort_by(|a, b| sorter(a, b));
        }

        let results: Vec<T> = results.into_iter().skip(self.skip_n).collect();
        let results = match self.take_n {
            Some(n) => results.into_iter().take(n).collect(),
            None => results,
        };
        Ok(results)
    }

    /// Sum a numeric field across all matching documents.
    pub fn sum<F: std::iter::Sum>(self, extract: impl Fn(&T) -> F) -> Result<F> {
        let items = self.resolve_candidates()?;
        let total = items
            .into_iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
            .map(|doc| extract(&doc))
            .sum();
        Ok(total)
    }

    /// Compute the average of a numeric field across all matching documents.
    pub fn avg(self, extract: impl Fn(&T) -> f64) -> Result<Option<f64>> {
        let items = self.resolve_candidates()?;
        let mut count = 0usize;
        let mut total = 0.0f64;
        for (_, doc) in &items {
            if self.filters.iter().all(|f| f(doc)) {
                total += extract(doc);
                count += 1;
            }
        }
        if count == 0 {
            Ok(None)
        } else {
            Ok(Some(total / count as f64))
        }
    }

    /// Find the minimum value of a field across all matching documents.
    pub fn min_by<V: PartialOrd>(self, extract: impl Fn(&T) -> V) -> Result<Option<V>> {
        let items = self.resolve_candidates()?;
        let mut result: Option<V> = None;
        for (_, doc) in &items {
            if self.filters.iter().all(|f| f(doc)) {
                let v = extract(doc);
                result = Some(match result {
                    Some(cur) if cur <= v => cur,
                    _ => v,
                });
            }
        }
        Ok(result)
    }

    /// Find the maximum value of a field across all matching documents.
    pub fn max_by<V: PartialOrd>(self, extract: impl Fn(&T) -> V) -> Result<Option<V>> {
        let items = self.resolve_candidates()?;
        let mut result: Option<V> = None;
        for (_, doc) in &items {
            if self.filters.iter().all(|f| f(doc)) {
                let v = extract(doc);
                result = Some(match result {
                    Some(cur) if cur >= v => cur,
                    _ => v,
                });
            }
        }
        Ok(result)
    }

    /// Resolve a single IndexOp to document IDs.
    fn resolve_single_op_ids(&self, op: &IndexOp) -> Option<Vec<String>> {
        match op {
            IndexOp::Eq {
                index_name, value, ..
            } => self.tree.index_lookup(index_name, value.as_ref()),
            IndexOp::Range {
                index_name,
                from,
                to,
            } => self
                .tree
                .index_range(index_name, from.as_ref(), to.as_ref()),
            IndexOp::Gt {
                index_name, value, ..
            } => self.tree.index_gt(index_name, value.as_ref()),
            IndexOp::Lt {
                index_name, value, ..
            } => self.tree.index_lt(index_name, value.as_ref()),
            IndexOp::Gte {
                index_name, value, ..
            } => self.tree.index_gte(index_name, value.as_ref()),
            IndexOp::Lte {
                index_name, value, ..
            } => self.tree.index_lte(index_name, value.as_ref()),
            IndexOp::Between {
                index_name,
                from,
                to,
            } => self
                .tree
                .index_range(index_name, from.as_ref(), to.as_ref()),
            IndexOp::Contains {
                index_name, value, ..
            } => self.tree.index_contains(index_name, value.as_ref()),
        }
    }

    /// Resolve all index ops to a set of candidate IDs (intersecting when multiple).
    fn resolve_candidate_ids(&self) -> Result<Vec<String>> {
        match self.index_ops.len() {
            0 => self.tree.list_ids(),
            1 => match self.resolve_single_op_ids(&self.index_ops[0]) {
                Some(ids) => Ok(ids),
                None => self.tree.list_ids(),
            },
            _ => {
                let mut sets: Vec<HashSet<String>> = Vec::new();
                for op in &self.index_ops {
                    match self.resolve_single_op_ids(op) {
                        Some(ids) => sets.push(ids.into_iter().collect()),
                        None => return self.tree.list_ids(),
                    }
                }
                let mut result = sets.remove(0);
                for set in sets {
                    result = result.intersection(&set).cloned().collect();
                }
                Ok(result.into_iter().collect())
            }
        }
    }

    /// Internal: resolve candidate set from index or full scan,
    /// applying nut filters when present.
    fn resolve_candidates(&self) -> Result<Vec<(String, T)>> {
        let ids = self.resolve_candidate_ids()?;
        if self.nut_filters.is_empty() {
            self.tree.crack_ids(&ids)
        } else {
            let mut result = Vec::new();
            for id in &ids {
                if let Some(nut) = self.tree.crack_nut(id)? {
                    if self.nut_filters.iter().all(|f| f(&nut)) {
                        result.push((id.clone(), nut.payload));
                    }
                }
            }
            Ok(result)
        }
    }
}
