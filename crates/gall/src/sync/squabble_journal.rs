use crate::sync::squabble::Squabble;
use parking_lot::RwLock;

/// A recorded squabble with serialized local and remote nut bytes for undo support.
#[derive(Debug, Clone)]
pub struct SquabbleRecord {
    pub squabble: Squabble,
    /// Serialized `Nut<T>` of the local version at conflict time.
    pub local_bytes: Vec<u8>,
    /// Serialized `Nut<T>` of the remote version at conflict time.
    pub remote_bytes: Vec<u8>,
}

/// Capped journal of squabble records, enabling conflict undo.
pub struct SquabbleJournal {
    records: RwLock<Vec<SquabbleRecord>>,
    max_records: usize,
}

impl SquabbleJournal {
    pub fn new(max_records: usize) -> Self {
        Self {
            records: RwLock::new(Vec::new()),
            max_records,
        }
    }

    /// Record a squabble. Evicts the oldest record when the cap is exceeded.
    pub fn record(&self, record: SquabbleRecord) {
        let mut records = self.records.write();
        if records.len() >= self.max_records {
            records.remove(0);
        }
        records.push(record);
    }

    /// All records for a given document ID, oldest first.
    pub fn for_id(&self, id: &str) -> Vec<SquabbleRecord> {
        self.records
            .read()
            .iter()
            .filter(|r| &*r.squabble.id == id)
            .cloned()
            .collect()
    }

    /// The most recent record for a given document ID.
    pub fn latest_for_id(&self, id: &str) -> Option<SquabbleRecord> {
        self.records
            .read()
            .iter()
            .rev()
            .find(|r| &*r.squabble.id == id)
            .cloned()
    }

    /// The most recent `limit` records, newest first.
    pub fn recent(&self, limit: usize) -> Vec<SquabbleRecord> {
        self.records
            .read()
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn len(&self) -> usize {
        self.records.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.read().is_empty()
    }

    pub fn clear(&self) {
        self.records.write().clear();
    }
}
