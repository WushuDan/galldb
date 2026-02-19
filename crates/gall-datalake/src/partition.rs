/// Partition strategies for distributing documents across multiple Parquet files.
///
/// Deterministic mapping from document ID to partition key.
pub trait PartitionStrategy: Send + Sync {
    fn partition_key(&self, id: &str) -> String;
}

/// Distributes IDs across N buckets using djb2 hash.
pub struct HashPartition {
    buckets: usize,
    pad_width: usize,
}

impl HashPartition {
    pub fn new(buckets: usize) -> Self {
        assert!(buckets > 0, "buckets must be > 0");
        let pad_width = format!("{}", buckets - 1).len();
        Self { buckets, pad_width }
    }
}

fn djb2(s: &str) -> u64 {
    let mut hash: u64 = 5381;
    for b in s.bytes() {
        hash = hash.wrapping_mul(33).wrapping_add(u64::from(b));
    }
    hash
}

impl PartitionStrategy for HashPartition {
    fn partition_key(&self, id: &str) -> String {
        let bucket = (djb2(id) % self.buckets as u64) as usize;
        format!("{:0>width$}", bucket, width = self.pad_width)
    }
}

/// Partition by first `len` characters of the ID.
pub struct PrefixPartition {
    len: usize,
}

impl PrefixPartition {
    pub fn new(len: usize) -> Self {
        assert!(len > 0, "prefix length must be > 0");
        Self { len }
    }
}

impl PartitionStrategy for PrefixPartition {
    fn partition_key(&self, id: &str) -> String {
        if id.len() < self.len {
            return "_short".to_string();
        }
        let prefix: String = id.chars().take(self.len).collect();
        prefix.replace(['/', '\\'], "_")
    }
}

/// Partition by a date string extracted from the ID.
///
/// Expects IDs to contain a date segment at a fixed position.
/// For example, `DatePartition::new(0, 10)` would extract `"2025-01-15"`
/// from an ID like `"2025-01-15_order_123"`.
///
/// If the ID is too short, falls back to `"_nodate"`.
pub struct DatePartition {
    start: usize,
    len: usize,
}

impl DatePartition {
    /// Create a partition that extracts `len` characters starting at byte `start` from the ID.
    pub fn new(start: usize, len: usize) -> Self {
        assert!(len > 0, "date length must be > 0");
        Self { start, len }
    }

    /// Convenience: extract a `YYYY-MM-DD` date (10 chars) from the beginning of the ID.
    pub fn ymd() -> Self {
        Self { start: 0, len: 10 }
    }

    /// Convenience: extract a `YYYY-MM` month (7 chars) from the beginning of the ID.
    pub fn ym() -> Self {
        Self { start: 0, len: 7 }
    }
}

impl PartitionStrategy for DatePartition {
    fn partition_key(&self, id: &str) -> String {
        if id.len() < self.start + self.len {
            return "_nodate".to_string();
        }
        let segment: String = id[self.start..self.start + self.len]
            .chars()
            .map(|c| {
                if c == '/' || c == '\\' || c == ':' {
                    '_'
                } else {
                    c
                }
            })
            .collect();
        segment
    }
}

/// Partition by a user-provided function that maps an ID to a partition key.
///
/// This is the most flexible strategy: the caller provides a closure that
/// determines the partition key for each ID.
pub struct ValuePartition {
    func: Box<dyn Fn(&str) -> String + Send + Sync>,
}

impl ValuePartition {
    pub fn new(func: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        Self {
            func: Box::new(func),
        }
    }
}

impl PartitionStrategy for ValuePartition {
    fn partition_key(&self, id: &str) -> String {
        let key = (self.func)(id);
        key.replace(['/', '\\'], "_")
    }
}

/// Compose multiple partition strategies into a single key by joining
/// individual partition keys with a separator.
///
/// Example: `CompositePartition::new(vec![date_part, hash_part], "-")`
/// might produce keys like `"2025-01-15-03"`.
pub struct CompositePartition {
    strategies: Vec<Box<dyn PartitionStrategy>>,
    separator: String,
}

impl CompositePartition {
    pub fn new(strategies: Vec<Box<dyn PartitionStrategy>>, separator: impl Into<String>) -> Self {
        assert!(!strategies.is_empty(), "must have at least one strategy");
        Self {
            strategies,
            separator: separator.into(),
        }
    }
}

impl PartitionStrategy for CompositePartition {
    fn partition_key(&self, id: &str) -> String {
        self.strategies
            .iter()
            .map(|s| s.partition_key(id))
            .collect::<Vec<_>>()
            .join(&self.separator)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_deterministic() {
        let h = HashPartition::new(8);
        let k1 = h.partition_key("abc");
        let k2 = h.partition_key("abc");
        assert_eq!(k1, k2);
    }

    #[test]
    fn prefix_short() {
        let p = PrefixPartition::new(5);
        assert_eq!(p.partition_key("ab"), "_short");
    }

    #[test]
    fn prefix_sanitizes() {
        let p = PrefixPartition::new(3);
        assert_eq!(p.partition_key("a/b_rest"), "a_b");
    }

    #[test]
    fn date_partition_ymd() {
        let d = DatePartition::ymd();
        assert_eq!(d.partition_key("2025-01-15_order_123"), "2025-01-15");
    }

    #[test]
    fn date_partition_ym() {
        let d = DatePartition::ym();
        assert_eq!(d.partition_key("2025-01_data"), "2025-01");
    }

    #[test]
    fn date_partition_short_id() {
        let d = DatePartition::ymd();
        assert_eq!(d.partition_key("short"), "_nodate");
    }

    #[test]
    fn value_partition_custom() {
        let v = ValuePartition::new(|id: &str| {
            if id.starts_with("vip") {
                "premium".to_string()
            } else {
                "standard".to_string()
            }
        });
        assert_eq!(v.partition_key("vip_user_1"), "premium");
        assert_eq!(v.partition_key("regular_user"), "standard");
    }

    #[test]
    fn composite_partition_joins() {
        let date = Box::new(DatePartition::ymd());
        let hash = Box::new(HashPartition::new(4));
        let comp = CompositePartition::new(vec![date, hash], "-");
        let key = comp.partition_key("2025-01-15_order_123");
        assert!(key.starts_with("2025-01-15-"));
    }

    #[test]
    fn composite_deterministic() {
        let strategies: Vec<Box<dyn PartitionStrategy>> = vec![
            Box::new(PrefixPartition::new(2)),
            Box::new(HashPartition::new(8)),
        ];
        let comp = CompositePartition::new(strategies, "/");
        let k1 = comp.partition_key("abcdef");
        let k2 = comp.partition_key("abcdef");
        assert_eq!(k1, k2);
    }
}
