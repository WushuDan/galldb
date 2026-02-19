use crate::error::{Error, Result};
use std::collections::HashMap;
use std::time::Instant;
use tracing::debug;

#[derive(Debug, Default)]
pub struct RootCtx {
    pub notes: Vec<String>,
    /// ID of the document being processed.
    pub document_id: Option<String>,
    /// Ordered list of transformation signatures applied so far.
    pub transformation_signatures: Vec<String>,
    /// Ephemeral key-value metadata for inter-root communication.
    pub metadata: HashMap<String, String>,
}

/// Describes a BytesRoot's identity and configuration.
#[derive(Debug, Clone)]
pub struct RootSignature {
    pub name: String,
    pub sequence: i32,
    pub description: String,
    pub parameters: Vec<(String, String)>,
}

/// Per-root timing and sizing from an instrumented pipeline run.
#[derive(Debug, Clone)]
pub struct PipelineStageMetrics {
    pub root_name: String,
    pub sequence: i32,
    pub elapsed_us: u64,
    pub input_bytes: usize,
    pub output_bytes: usize,
}

/// Aggregate metrics from an instrumented pipeline run.
#[derive(Debug, Clone)]
pub struct PipelineMetrics {
    pub stages: Vec<PipelineStageMetrics>,
    pub total_elapsed_us: u64,
    pub input_bytes: usize,
    pub output_bytes: usize,
}

pub trait BytesRoot: Send + Sync {
    fn name(&self) -> &str;
    fn sequence(&self) -> i32;
    fn on_stash(&self, data: Vec<u8>, ctx: &mut RootCtx) -> Result<Vec<u8>>;
    fn on_crack(&self, data: Vec<u8>, ctx: &mut RootCtx) -> Result<Vec<u8>>;

    /// Returns a signature describing this root's identity and configuration.
    fn signature(&self) -> RootSignature {
        RootSignature {
            name: self.name().to_string(),
            sequence: self.sequence(),
            description: String::new(),
            parameters: Vec::new(),
        }
    }
}

pub trait TypedMiddleware<T>: Send + Sync {
    fn name(&self) -> &str;
    fn before_stash(&self, _id: &str, _item: &T) -> Result<()> {
        Ok(())
    }
    fn after_crack(&self, _id: &str, _item: &T) -> Result<()> {
        Ok(())
    }
}

pub struct RootPipeline<T> {
    typed: Vec<Box<dyn TypedMiddleware<T>>>,
    bytes: Vec<Box<dyn BytesRoot>>,
}

impl<T> Default for RootPipeline<T> {
    fn default() -> Self {
        Self {
            typed: Vec::new(),
            bytes: Vec::new(),
        }
    }
}

impl<T> RootPipeline<T> {
    pub fn add_typed(&mut self, mw: impl TypedMiddleware<T> + 'static) {
        self.typed.push(Box::new(mw));
    }

    pub fn add_typed_boxed(&mut self, mw: Box<dyn TypedMiddleware<T>>) {
        self.typed.push(mw);
    }

    pub fn add_root(&mut self, root: impl BytesRoot + 'static) {
        self.bytes.push(Box::new(root));
        self.bytes.sort_by_key(|r| r.sequence());
    }

    pub fn add_root_boxed(&mut self, root: Box<dyn BytesRoot>) {
        self.bytes.push(root);
        self.bytes.sort_by_key(|r| r.sequence());
    }

    pub fn typed(&self) -> &[Box<dyn TypedMiddleware<T>>] {
        &self.typed
    }

    /// Returns (name, sequence) for each registered BytesRoot, in execution order.
    pub fn list_roots(&self) -> Vec<(&str, i32)> {
        self.bytes
            .iter()
            .map(|r| (r.name(), r.sequence()))
            .collect()
    }

    /// Read-only access to the bytes roots slice.
    pub fn bytes_roots(&self) -> &[Box<dyn BytesRoot>] {
        &self.bytes
    }

    /// Remove a BytesRoot by name. Returns the removed root, or None if not found.
    pub fn remove_root(&mut self, name: &str) -> Option<Box<dyn BytesRoot>> {
        if let Some(pos) = self.bytes.iter().position(|r| r.name() == name) {
            Some(self.bytes.remove(pos))
        } else {
            None
        }
    }

    /// Collect signatures from all registered BytesRoots.
    pub fn signatures(&self) -> Vec<RootSignature> {
        self.bytes.iter().map(|r| r.signature()).collect()
    }

    pub fn process_stash(&self, mut data: Vec<u8>, ctx: &mut RootCtx) -> Result<Vec<u8>> {
        for r in &self.bytes {
            debug!(
                root = r.name(),
                seq = r.sequence(),
                bytes = data.len(),
                "pipeline stash stage"
            );
            data = r.on_stash(data, ctx)?;
        }
        Ok(data)
    }

    pub fn process_crack(&self, mut data: Vec<u8>, ctx: &mut RootCtx) -> Result<Vec<u8>> {
        for r in self.bytes.iter().rev() {
            debug!(
                root = r.name(),
                seq = r.sequence(),
                bytes = data.len(),
                "pipeline crack stage"
            );
            data = r.on_crack(data, ctx)?;
        }
        Ok(data)
    }

    /// Like `process_stash` but records per-root timing and byte sizes.
    pub fn process_stash_instrumented(
        &self,
        mut data: Vec<u8>,
        ctx: &mut RootCtx,
    ) -> Result<(Vec<u8>, PipelineMetrics)> {
        let overall_start = Instant::now();
        let input_bytes = data.len();
        let mut stages = Vec::with_capacity(self.bytes.len());
        for r in &self.bytes {
            let stage_input = data.len();
            let start = Instant::now();
            data = r.on_stash(data, ctx)?;
            let elapsed_us = start.elapsed().as_micros() as u64;
            ctx.transformation_signatures
                .push(r.signature().name.clone());
            stages.push(PipelineStageMetrics {
                root_name: r.name().to_string(),
                sequence: r.sequence(),
                elapsed_us,
                input_bytes: stage_input,
                output_bytes: data.len(),
            });
        }
        let metrics = PipelineMetrics {
            stages,
            total_elapsed_us: overall_start.elapsed().as_micros() as u64,
            input_bytes,
            output_bytes: data.len(),
        };
        Ok((data, metrics))
    }

    /// Like `process_crack` but records per-root timing and byte sizes.
    pub fn process_crack_instrumented(
        &self,
        mut data: Vec<u8>,
        ctx: &mut RootCtx,
    ) -> Result<(Vec<u8>, PipelineMetrics)> {
        let overall_start = Instant::now();
        let input_bytes = data.len();
        let mut stages = Vec::with_capacity(self.bytes.len());
        for r in self.bytes.iter().rev() {
            let stage_input = data.len();
            let start = Instant::now();
            data = r.on_crack(data, ctx)?;
            let elapsed_us = start.elapsed().as_micros() as u64;
            ctx.transformation_signatures
                .push(r.signature().name.clone());
            stages.push(PipelineStageMetrics {
                root_name: r.name().to_string(),
                sequence: r.sequence(),
                elapsed_us,
                input_bytes: stage_input,
                output_bytes: data.len(),
            });
        }
        let metrics = PipelineMetrics {
            stages,
            total_elapsed_us: overall_start.elapsed().as_micros() as u64,
            input_bytes,
            output_bytes: data.len(),
        };
        Ok((data, metrics))
    }
}

/// Test helper: append suffix on stash; strip it on crack.
pub struct SuffixRoot {
    name: String,
    sequence: i32,
    suffix: Vec<u8>,
}

impl SuffixRoot {
    pub fn new(name: impl Into<String>, sequence: i32, suffix: impl Into<Vec<u8>>) -> Self {
        Self {
            name: name.into(),
            sequence,
            suffix: suffix.into(),
        }
    }
}

impl BytesRoot for SuffixRoot {
    fn name(&self) -> &str {
        &self.name
    }
    fn sequence(&self) -> i32 {
        self.sequence
    }

    fn on_stash(&self, mut data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        data.extend_from_slice(&self.suffix);
        Ok(data)
    }

    fn on_crack(&self, mut data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        if data.len() < self.suffix.len() || !data.ends_with(&self.suffix) {
            return Err(Error::middleware(format!("{}: suffix mismatch", self.name)));
        }
        data.truncate(data.len() - self.suffix.len());
        Ok(data)
    }

    fn signature(&self) -> RootSignature {
        RootSignature {
            name: self.name.clone(),
            sequence: self.sequence,
            description: "Appends/strips a suffix for testing".to_string(),
            parameters: vec![("suffix_len".to_string(), self.suffix.len().to_string())],
        }
    }
}
