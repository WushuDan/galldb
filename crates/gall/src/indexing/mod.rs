pub mod composite;
pub mod computed;
pub mod identity;
pub mod scalar;
pub mod text;
pub mod timeseries;

use crate::error::Result;
use chrono::{DateTime, Utc};
use std::any::Any;
use std::sync::Arc;

/// The type of an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexType {
    Identity,
    Scalar,
    Composite,
    Computed,
    Text,
    TimeSeries,
}

/// The current state of an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IndexState {
    Building,
    #[default]
    Ready,
    Error,
}

/// Statistics about an index.
#[derive(Debug, Clone, Default)]
pub struct IndexStats {
    pub name: String,
    pub entry_count: usize,
    pub unique_values: usize,
    pub selectivity: f64,
    pub index_type: Option<IndexType>,
    pub memory_usage_bytes: Option<usize>,
    pub last_updated: Option<DateTime<Utc>>,
}

/// Maintained automatically by `Tree` on every stash/toss.
///
/// Implementations must be `Send + Sync` so they can live inside
/// a shared `Tree`.
pub trait Index<T>: Send + Sync {
    fn name(&self) -> &str;
    fn add(&self, id: &str, doc: &T) -> Result<()>;
    fn remove(&self, id: &str);
    fn clear(&self);
    fn stats(&self) -> IndexStats;

    /// Look up document IDs by exact value equality.
    /// `value` is downcasted to the index's property type.
    fn lookup_ids(&self, _value: &dyn Any) -> Option<Vec<String>> {
        None
    }

    /// Look up document IDs within a range `[from, to]`.
    fn range_ids(&self, _from: &dyn Any, _to: &dyn Any) -> Option<Vec<String>> {
        None
    }

    fn supports_lookup(&self) -> bool {
        false
    }

    fn supports_range(&self) -> bool {
        false
    }

    fn index_type(&self) -> IndexType {
        IndexType::Identity
    }

    fn supports_contains(&self) -> bool {
        false
    }

    fn contains_ids(&self, _value: &dyn Any) -> Option<Vec<String>> {
        None
    }

    /// Look up document IDs where the indexed value is greater than `value`.
    fn gt_ids(&self, _value: &dyn Any) -> Option<Vec<String>> {
        None
    }

    /// Look up document IDs where the indexed value is less than `value`.
    fn lt_ids(&self, _value: &dyn Any) -> Option<Vec<String>> {
        None
    }

    /// Look up document IDs where the indexed value is greater than or equal to `value`.
    fn gte_ids(&self, _value: &dyn Any) -> Option<Vec<String>> {
        None
    }

    /// Look up document IDs where the indexed value is less than or equal to `value`.
    fn lte_ids(&self, _value: &dyn Any) -> Option<Vec<String>> {
        None
    }
}

impl<T, I: Index<T>> Index<T> for Arc<I> {
    fn name(&self) -> &str {
        (**self).name()
    }
    fn add(&self, id: &str, doc: &T) -> Result<()> {
        (**self).add(id, doc)
    }
    fn remove(&self, id: &str) {
        (**self).remove(id)
    }
    fn clear(&self) {
        (**self).clear()
    }
    fn stats(&self) -> IndexStats {
        (**self).stats()
    }
    fn lookup_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        (**self).lookup_ids(value)
    }
    fn range_ids(&self, from: &dyn Any, to: &dyn Any) -> Option<Vec<String>> {
        (**self).range_ids(from, to)
    }
    fn supports_lookup(&self) -> bool {
        (**self).supports_lookup()
    }
    fn supports_range(&self) -> bool {
        (**self).supports_range()
    }
    fn index_type(&self) -> IndexType {
        (**self).index_type()
    }
    fn supports_contains(&self) -> bool {
        (**self).supports_contains()
    }
    fn contains_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        (**self).contains_ids(value)
    }
    fn gt_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        (**self).gt_ids(value)
    }
    fn lt_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        (**self).lt_ids(value)
    }
    fn gte_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        (**self).gte_ids(value)
    }
    fn lte_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        (**self).lte_ids(value)
    }
}
