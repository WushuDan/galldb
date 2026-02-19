use crate::error::{Error, Result};
use crate::middleware::{BytesRoot, RootCtx, RootSignature};

/// A closure-based bytes-level policy check.
pub type BytesPolicyFn = Box<dyn Fn(&[u8]) -> Result<()> + Send + Sync>;

/// A [`BytesRoot`] that validates (but does not transform) byte payloads.
///
/// Runs at sequence **50** by default — before compression and encryption.
/// Returns `Error::Policy` on violation.
pub struct PolicyRoot {
    name: String,
    seq: i32,
    stash_check: Option<BytesPolicyFn>,
    crack_check: Option<BytesPolicyFn>,
}

impl PolicyRoot {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            seq: 50,
            stash_check: None,
            crack_check: None,
        }
    }

    pub fn with_sequence(mut self, seq: i32) -> Self {
        self.seq = seq;
        self
    }

    pub fn with_stash_check(mut self, check: BytesPolicyFn) -> Self {
        self.stash_check = Some(check);
        self
    }

    pub fn with_crack_check(mut self, check: BytesPolicyFn) -> Self {
        self.crack_check = Some(check);
        self
    }

    /// Convenience: create a PolicyRoot that rejects payloads exceeding
    /// `max_bytes` on stash.
    pub fn max_size(name: impl Into<String>, max_bytes: usize) -> Self {
        let name = name.into();
        let rule_name = name.clone();
        Self::new(name).with_stash_check(Box::new(move |data: &[u8]| {
            if data.len() > max_bytes {
                Err(Error::policy(format!(
                    "{}: payload size {} exceeds max {}",
                    rule_name,
                    data.len(),
                    max_bytes
                )))
            } else {
                Ok(())
            }
        }))
    }
}

impl BytesRoot for PolicyRoot {
    fn name(&self) -> &str {
        &self.name
    }

    fn sequence(&self) -> i32 {
        self.seq
    }

    fn on_stash(&self, data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        if let Some(ref check) = self.stash_check {
            check(&data)?;
        }
        Ok(data) // pass-through
    }

    fn on_crack(&self, data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        if let Some(ref check) = self.crack_check {
            check(&data)?;
        }
        Ok(data) // pass-through
    }

    fn signature(&self) -> RootSignature {
        RootSignature {
            name: self.name.clone(),
            sequence: self.seq,
            description: "Byte-level policy validation (no transform)".to_string(),
            parameters: vec![
                (
                    "has_stash_check".to_string(),
                    self.stash_check.is_some().to_string(),
                ),
                (
                    "has_crack_check".to_string(),
                    self.crack_check.is_some().to_string(),
                ),
            ],
        }
    }
}
