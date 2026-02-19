use crate::error::{Error, Result};
use crate::policy::PolicyRule;
use std::time::Duration;

/// Reject documents that do not carry an expiration within the allowed
/// maximum TTL.
///
/// This rule operates on the typed document, not the `Nut` envelope,
/// so it validates user-supplied TTL metadata if the document type
/// exposes it.  For `Nut`-level TTL enforcement, use the built-in
/// `cleanup_expired_nuts` mechanism.
pub struct MaxTtlRule {
    max_ttl: Duration,
}

impl MaxTtlRule {
    pub fn new(max_ttl: Duration) -> Self {
        Self { max_ttl }
    }

    pub fn max_ttl(&self) -> Duration {
        self.max_ttl
    }
}

/// Trait for document types that carry their own TTL hint.
pub trait HasTtl {
    fn ttl(&self) -> Option<Duration>;
}

impl<T: HasTtl + Send + Sync + 'static> PolicyRule<T> for MaxTtlRule {
    fn name(&self) -> &str {
        "max_ttl"
    }

    fn check_stash(&self, id: &str, item: &T) -> Result<()> {
        if let Some(ttl) = item.ttl() {
            if ttl > self.max_ttl {
                return Err(Error::middleware(format!(
                    "document '{id}' TTL ({ttl:?}) exceeds maximum ({:?})",
                    self.max_ttl,
                )));
            }
        }
        Ok(())
    }
}
