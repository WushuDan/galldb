use super::{Index, IndexStats, IndexType};
use crate::error::Result;
use parking_lot::RwLock;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// A pluggable tokenizer for [`TextIndex`].
pub trait Tokenizer: Send + Sync {
    fn tokenize(&self, text: &str) -> Vec<String>;
}

/// Default tokenizer that splits on whitespace and lowercases.
pub struct SimpleTokenizer;

impl Tokenizer for SimpleTokenizer {
    fn tokenize(&self, text: &str) -> Vec<String> {
        text.split_whitespace()
            .map(|w| w.to_lowercase())
            .filter(|w| !w.is_empty())
            .collect()
    }
}

/// A full-text search index backed by an inverted index.
///
/// Supports TF-IDF ranked search, prefix matching, and contains queries.
pub struct TextIndex<T> {
    idx_name: String,
    extractor: Arc<dyn Fn(&T) -> String + Send + Sync>,
    tokenizer: Box<dyn Tokenizer>,
    /// token -> set of doc IDs
    inverted: RwLock<BTreeMap<String, BTreeSet<String>>>,
    /// doc ID -> list of tokens
    forward: RwLock<HashMap<String, Vec<String>>>,
    last_updated_ms: AtomicI64,
}

impl<T> TextIndex<T> {
    /// Create a new text index with the default [`SimpleTokenizer`].
    pub fn new(
        name: impl Into<String>,
        extractor: impl Fn(&T) -> String + Send + Sync + 'static,
    ) -> Self {
        Self {
            idx_name: name.into(),
            extractor: Arc::new(extractor),
            tokenizer: Box::new(SimpleTokenizer),
            inverted: RwLock::new(BTreeMap::new()),
            forward: RwLock::new(HashMap::new()),
            last_updated_ms: AtomicI64::new(0),
        }
    }

    /// Replace the tokenizer with a custom one.
    pub fn with_tokenizer(mut self, tokenizer: impl Tokenizer + 'static) -> Self {
        self.tokenizer = Box::new(tokenizer);
        self
    }

    /// TF-IDF ranked search. Returns `(doc_id, score)` sorted by score
    /// descending.
    ///
    /// For each query token, score = `1.0 / (number of docs containing
    /// that token)`. A document's total score is the sum across all
    /// matching query tokens.
    pub fn search(&self, query: &str) -> Vec<(String, f64)> {
        let tokens = self.tokenizer.tokenize(query);
        let inv = self.inverted.read();

        let mut scores: HashMap<String, f64> = HashMap::new();
        for token in &tokens {
            if let Some(doc_ids) = inv.get(token) {
                let idf = 1.0 / doc_ids.len() as f64;
                for id in doc_ids {
                    *scores.entry(id.clone()).or_default() += idf;
                }
            }
        }

        let mut results: Vec<(String, f64)> = scores.into_iter().collect();
        results.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        results
    }

    /// Find all tokens starting with `prefix`, return the union of their
    /// doc IDs.
    pub fn prefix_search(&self, prefix: &str) -> Vec<String> {
        let inv = self.inverted.read();
        let prefix_lower = prefix.to_lowercase();
        let mut ids = BTreeSet::new();
        for (token, doc_ids) in inv.range(prefix_lower.clone()..) {
            if token.starts_with(&prefix_lower) {
                ids.extend(doc_ids.iter().cloned());
            } else {
                break;
            }
        }
        ids.into_iter().collect()
    }

    /// Return doc IDs that contain ALL tokens from `text`.
    pub fn contains(&self, text: &str) -> Vec<String> {
        let tokens = self.tokenizer.tokenize(text);
        if tokens.is_empty() {
            return Vec::new();
        }

        let inv = self.inverted.read();

        let mut sets: Vec<&BTreeSet<String>> = Vec::new();
        for token in &tokens {
            match inv.get(token) {
                Some(doc_ids) => sets.push(doc_ids),
                None => return Vec::new(), // A token has no matches -> intersection is empty
            }
        }

        // Intersect all sets.
        let mut iter = sets.into_iter();
        let first = iter.next().unwrap();
        let mut result: BTreeSet<String> = first.clone();
        for set in iter {
            result = result.intersection(set).cloned().collect();
        }

        result.into_iter().collect()
    }
}

impl<T: Send + Sync + 'static> Index<T> for TextIndex<T> {
    fn name(&self) -> &str {
        &self.idx_name
    }

    fn add(&self, id: &str, doc: &T) -> Result<()> {
        let text = (self.extractor)(doc);
        let tokens = self.tokenizer.tokenize(&text);

        // Remove previous entry if exists.
        self.remove(id);

        // Update inverted index.
        let mut inv = self.inverted.write();
        for token in &tokens {
            inv.entry(token.clone()).or_default().insert(id.to_string());
        }
        drop(inv);

        // Update forward index.
        let mut fwd = self.forward.write();
        fwd.insert(id.to_string(), tokens);

        self.last_updated_ms
            .store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);
        Ok(())
    }

    fn remove(&self, id: &str) {
        let mut fwd = self.forward.write();
        if let Some(tokens) = fwd.remove(id) {
            let mut inv = self.inverted.write();
            for token in &tokens {
                if let Some(set) = inv.get_mut(token) {
                    set.remove(id);
                    if set.is_empty() {
                        inv.remove(token);
                    }
                }
            }
        }
    }

    fn clear(&self) {
        self.inverted.write().clear();
        self.forward.write().clear();
    }

    fn stats(&self) -> IndexStats {
        let inv = self.inverted.read();
        let fwd = self.forward.read();
        let entry_count = fwd.len();
        let unique_values = inv.len();
        // Approximate: each token entry ~64 bytes, each forward entry ~128 bytes
        let per_entry = 128 + 64;
        let last_ms = self.last_updated_ms.load(Ordering::Relaxed);
        IndexStats {
            name: self.idx_name.clone(),
            entry_count,
            unique_values,
            selectivity: if entry_count > 0 {
                unique_values as f64 / entry_count as f64
            } else {
                0.0
            },
            index_type: Some(IndexType::Text),
            memory_usage_bytes: Some(entry_count * per_entry),
            last_updated: if last_ms > 0 {
                chrono::DateTime::from_timestamp_millis(last_ms)
            } else {
                None
            },
        }
    }

    fn index_type(&self) -> IndexType {
        IndexType::Text
    }

    fn supports_contains(&self) -> bool {
        true
    }

    fn contains_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let text = value.downcast_ref::<String>()?;
        Some(self.contains(text))
    }
}
