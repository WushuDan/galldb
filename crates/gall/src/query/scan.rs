use crate::error::Result;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::hash::Hash;

/// Closure-based full-scan query built from `Tree::scan()`.
///
/// ```ignore
/// let results = tree.scan()
///     .filter(|u| u.age >= 18)
///     .order_by(|a, b| a.name.cmp(&b.name))
///     .take(10)
///     .execute()?;
/// ```
type FilterFn<T> = Box<dyn Fn(&T) -> bool>;
type SorterFn<T> = Box<dyn Fn(&T, &T) -> Ordering>;

pub struct ScanQuery<T> {
    items: Vec<(String, T)>,
    filters: Vec<FilterFn<T>>,
    sorter: Option<SorterFn<T>>,
    skip_n: usize,
    take_n: Option<usize>,
}

impl<T: Clone> ScanQuery<T> {
    pub(crate) fn new(items: Vec<(String, T)>) -> Self {
        Self {
            items,
            filters: Vec::new(),
            sorter: None,
            skip_n: 0,
            take_n: None,
        }
    }

    pub fn filter(mut self, f: impl Fn(&T) -> bool + 'static) -> Self {
        self.filters.push(Box::new(f));
        self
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

    /// Returns the first matching result, or `None` if no matches.
    pub fn first(self) -> Result<Option<T>> {
        Ok(self.take(1).execute()?.into_iter().next())
    }

    /// Execute the query and return matching documents.
    pub fn execute(self) -> Result<Vec<T>> {
        let mut results: Vec<T> = self
            .items
            .into_iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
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

    /// Return the newest `n` documents (by insertion order, most recent first).
    pub fn newest(mut self, n: usize) -> Self {
        self.items.reverse();
        self.take_n = Some(n);
        self
    }

    /// Return the oldest `n` documents (by insertion order).
    pub fn oldest(mut self, n: usize) -> Self {
        self.take_n = Some(n);
        self
    }

    /// Count matching documents without materializing the results.
    pub fn count(self) -> Result<usize> {
        let count = self
            .items
            .iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
            .count();
        Ok(count)
    }

    /// Remove duplicates by a key extracted from each document.
    pub fn distinct_by<K>(self, key_fn: impl Fn(&T) -> K + 'static) -> Self
    where
        K: Eq + Hash,
    {
        let mut seen = HashSet::new();
        let items: Vec<(String, T)> = self
            .items
            .into_iter()
            .filter(|(_, doc)| {
                let k = key_fn(doc);
                seen.insert(k)
            })
            .collect();
        ScanQuery {
            items,
            filters: self.filters,
            sorter: self.sorter,
            skip_n: self.skip_n,
            take_n: self.take_n,
        }
    }

    /// Sum a numeric field across all matching documents.
    pub fn sum<F: std::iter::Sum>(self, extract: impl Fn(&T) -> F) -> Result<F> {
        let total = self
            .items
            .iter()
            .map(|(_, doc)| doc)
            .filter(|doc| self.filters.iter().all(|f| f(doc)))
            .map(&extract)
            .sum();
        Ok(total)
    }

    /// Compute the average of a numeric field across all matching documents.
    pub fn avg(self, extract: impl Fn(&T) -> f64) -> Result<Option<f64>> {
        let mut count = 0usize;
        let mut total = 0.0f64;
        for (_, doc) in &self.items {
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
        let mut result: Option<V> = None;
        for (_, doc) in &self.items {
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
        let mut result: Option<V> = None;
        for (_, doc) in &self.items {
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
}

/// Wrapper for index-driven queries.
///
/// Given a set of pre-resolved document IDs (from an index lookup),
/// loads the documents from the tree.
pub struct IndexScanQuery<T> {
    items: Vec<(String, T)>,
}

impl<T: Clone> IndexScanQuery<T> {
    pub(crate) fn new(items: Vec<(String, T)>) -> Self {
        Self { items }
    }

    pub fn execute(self) -> Result<Vec<T>> {
        Ok(self.items.into_iter().map(|(_, doc)| doc).collect())
    }

    pub fn count(&self) -> usize {
        self.items.len()
    }

    pub fn ids(&self) -> Vec<String> {
        self.items.iter().map(|(id, _)| id.clone()).collect()
    }
}
