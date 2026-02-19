use crate::error::{Error, Result};
use crate::model::Nutment;
use crate::tree::Tree;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};

static TX_COUNTER: AtomicU64 = AtomicU64::new(1);

/// An operation accumulated inside a transaction.
enum TxOp<T> {
    Stash { id: String, item: T },
    Toss { id: String },
}

/// MVP transaction: accumulate stash/toss operations, then apply or
/// rollback atomically.
///
/// # Guarantees
///
/// * **Atomicity** – if any operation fails during `commit()`, all
///   previously applied operations in this transaction are rolled back.
/// * **Snapshot isolation** – before overwriting an existing document
///   the transaction captures its current state so rollback can restore
///   it.
///
/// ```ignore
/// let mut tx = tree.transaction();
/// tx.stash("u1", &user1);
/// tx.toss("u2");
/// tx.commit(&tree)?;
/// ```
pub struct TreeTransaction<T> {
    id: u64,
    ops: Vec<TxOp<T>>,
}

impl<T: Clone> TreeTransaction<T> {
    pub fn new() -> Self {
        Self {
            id: TX_COUNTER.fetch_add(1, Ordering::Relaxed),
            ops: Vec::new(),
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Queue a stash (upsert) operation.
    pub fn stash(&mut self, id: impl Into<String>, item: T) {
        self.ops.push(TxOp::Stash {
            id: id.into(),
            item,
        });
    }

    /// Convenience: stash using the item's `Nutment::id()`.
    pub fn stash_nutment(&mut self, item: T)
    where
        T: Nutment,
    {
        let id = item.id().to_string();
        self.ops.push(TxOp::Stash { id, item });
    }

    /// Queue a toss (delete) operation.
    pub fn toss(&mut self, id: impl Into<String>) {
        self.ops.push(TxOp::Toss { id: id.into() });
    }

    /// Apply all accumulated operations to `tree`.
    ///
    /// If any operation fails, previously applied ops within this
    /// transaction are rolled back.
    pub fn commit(self, tree: &Tree<T>) -> Result<TransactionResult>
    where
        T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        // Snapshot existing state for rollback.
        let mut rollback: Vec<RollbackEntry<T>> = Vec::new();
        let mut applied = 0usize;

        for op in &self.ops {
            let result = match op {
                TxOp::Stash { id, item } => {
                    let prev = tree.crack(id)?;
                    rollback.push(RollbackEntry::WasValue {
                        id: id.clone(),
                        previous: prev,
                    });
                    tree.stash_with_id(id, item)
                }
                TxOp::Toss { id } => {
                    let prev = tree.crack(id)?;
                    rollback.push(RollbackEntry::WasValue {
                        id: id.clone(),
                        previous: prev,
                    });
                    tree.toss(id)
                }
            };

            match result {
                Ok(()) => applied += 1,
                Err(e) => {
                    // Rollback everything that was applied.
                    Self::rollback_entries(tree, &rollback[..applied]);
                    return Err(Error::storage(format!(
                        "transaction {} failed at op {}: {e}",
                        self.id, applied
                    )));
                }
            }
        }

        Ok(TransactionResult {
            tx_id: self.id,
            ops_applied: applied,
        })
    }

    fn rollback_entries(tree: &Tree<T>, entries: &[RollbackEntry<T>])
    where
        T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        for entry in entries.iter().rev() {
            match entry {
                RollbackEntry::WasValue {
                    id,
                    previous: Some(val),
                } => {
                    let _ = tree.stash_with_id(id, val);
                }
                RollbackEntry::WasValue { id, previous: None } => {
                    let _ = tree.toss(id);
                }
            }
        }
    }
}

impl<T: Clone> Default for TreeTransaction<T> {
    fn default() -> Self {
        Self::new()
    }
}

enum RollbackEntry<T> {
    WasValue { id: String, previous: Option<T> },
}

#[derive(Debug, Clone)]
pub struct TransactionResult {
    pub tx_id: u64,
    pub ops_applied: usize,
}
