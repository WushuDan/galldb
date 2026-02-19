#[allow(unused_imports)]
use crate::error::Error;
use crate::error::Result;
use crate::middleware::{BytesRoot, RootCtx};

/// Abstraction over compression algorithms.
pub trait CompressionProvider: Send + Sync {
    fn compress(&self, data: &[u8]) -> Result<Vec<u8>>;
    fn decompress(&self, data: &[u8]) -> Result<Vec<u8>>;
    fn name(&self) -> &str;
}

/// Passthrough — no compression applied.
pub struct NoCompression;

impl CompressionProvider for NoCompression {
    fn compress(&self, data: &[u8]) -> Result<Vec<u8>> {
        Ok(data.to_vec())
    }
    fn decompress(&self, data: &[u8]) -> Result<Vec<u8>> {
        Ok(data.to_vec())
    }
    fn name(&self) -> &str {
        "none"
    }
}

/// Gzip compression via `flate2`. Available when the `compression` feature
/// is enabled.
#[cfg(feature = "compression")]
pub struct GzipProvider {
    level: flate2::Compression,
}

#[cfg(feature = "compression")]
impl GzipProvider {
    pub fn new(level: u32) -> Self {
        Self {
            level: flate2::Compression::new(level),
        }
    }

    pub fn default_level() -> Self {
        Self::new(6)
    }
}

#[cfg(feature = "compression")]
impl CompressionProvider for GzipProvider {
    fn compress(&self, data: &[u8]) -> Result<Vec<u8>> {
        use flate2::write::GzEncoder;
        use std::io::Write;

        let mut encoder = GzEncoder::new(Vec::new(), self.level);
        encoder
            .write_all(data)
            .map_err(|e| Error::middleware(format!("gzip compress: {e}")))?;
        encoder
            .finish()
            .map_err(|e| Error::middleware(format!("gzip finish: {e}")))
    }

    fn decompress(&self, data: &[u8]) -> Result<Vec<u8>> {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let mut decoder = GzDecoder::new(data);
        let mut buf = Vec::new();
        decoder
            .read_to_end(&mut buf)
            .map_err(|e| Error::middleware(format!("gzip decompress: {e}")))?;
        Ok(buf)
    }

    fn name(&self) -> &str {
        "gzip"
    }
}

/// Brotli compression via the `brotli` crate. Available when the
/// `brotli-compression` feature is enabled.
#[cfg(feature = "brotli-compression")]
pub struct BrotliProvider {
    quality: u32,
}

#[cfg(feature = "brotli-compression")]
impl BrotliProvider {
    /// Create a new Brotli provider with the given quality level (0–11).
    pub fn new(quality: u32) -> Self {
        Self {
            quality: quality.min(11),
        }
    }

    /// Create a provider with the default quality level (6).
    pub fn default_level() -> Self {
        Self::new(6)
    }
}

#[cfg(feature = "brotli-compression")]
impl CompressionProvider for BrotliProvider {
    fn compress(&self, data: &[u8]) -> Result<Vec<u8>> {
        let mut output = Vec::new();
        {
            let mut writer = brotli::CompressorWriter::new(&mut output, 4096, self.quality, 22);
            std::io::Write::write_all(&mut writer, data)
                .map_err(|e| Error::middleware(format!("brotli compress: {e}")))?;
        }
        Ok(output)
    }

    fn decompress(&self, data: &[u8]) -> Result<Vec<u8>> {
        let mut output = Vec::new();
        brotli::BrotliDecompress(&mut std::io::Cursor::new(data), &mut output)
            .map_err(|e| Error::middleware(format!("brotli decompress: {e}")))?;
        Ok(output)
    }

    fn name(&self) -> &str {
        "brotli"
    }
}

/// A [`BytesRoot`] that compresses on stash and decompresses on crack.
///
/// Runs at sequence **100** by default, ensuring compression happens
/// before encryption (sequence 200).
pub struct CompressionRoot {
    provider: Box<dyn CompressionProvider>,
    seq: i32,
}

impl CompressionRoot {
    pub fn new(provider: impl CompressionProvider + 'static) -> Self {
        Self {
            provider: Box::new(provider),
            seq: 100,
        }
    }

    pub fn with_sequence(mut self, seq: i32) -> Self {
        self.seq = seq;
        self
    }
}

impl BytesRoot for CompressionRoot {
    fn name(&self) -> &str {
        "compression"
    }

    fn sequence(&self) -> i32 {
        self.seq
    }

    fn on_stash(&self, data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        self.provider.compress(&data)
    }

    fn on_crack(&self, data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        self.provider.decompress(&data)
    }

    fn signature(&self) -> crate::middleware::RootSignature {
        crate::middleware::RootSignature {
            name: "compression".to_string(),
            sequence: self.seq,
            description: "Compresses on stash, decompresses on crack".to_string(),
            parameters: vec![("provider".to_string(), self.provider.name().to_string())],
        }
    }
}
