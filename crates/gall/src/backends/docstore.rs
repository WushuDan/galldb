use crate::error::{Error, Result};
use crate::trunk::{Trunk, TrunkCapabilities};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

/// Append-only NDJSON log trunk.
///
/// Every write appends a JSON line to a single log file.  On startup
/// the log is replayed to reconstruct current state.  Supports full
/// version history (every stash/toss is recorded).
///
/// Layout: `{base_dir}/{collection}.ndjson`
pub struct DocStoreTrunk {
    path: PathBuf,
    state: Mutex<HashMap<String, Vec<u8>>>,
}

#[derive(Serialize, Deserialize)]
struct LogEntry {
    op: LogOp,
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<String>, // base64-encoded bytes
}

#[derive(Serialize, Deserialize)]
enum LogOp {
    #[serde(rename = "s")]
    Stash,
    #[serde(rename = "t")]
    Toss,
}

impl DocStoreTrunk {
    pub fn new(base_dir: impl Into<PathBuf>, collection: &str) -> Result<Self> {
        let base = base_dir.into();
        fs::create_dir_all(&base)?;
        let path = base.join(format!("{collection}.ndjson"));

        let state = Self::replay(&path)?;
        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    fn replay(path: &PathBuf) -> Result<HashMap<String, Vec<u8>>> {
        let mut state = HashMap::new();
        let file = match fs::File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(state),
            Err(e) => return Err(Error::Io(e)),
        };
        let reader = BufReader::new(file);
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: LogEntry =
                serde_json::from_str(&line).map_err(|e| Error::serialization(e.to_string()))?;
            match entry.op {
                LogOp::Stash => {
                    if let Some(data) = entry.data {
                        let bytes = base64_decode(&data)?;
                        state.insert(entry.id, bytes);
                    }
                }
                LogOp::Toss => {
                    state.remove(&entry.id);
                }
            }
        }
        Ok(state)
    }

    fn append(&self, entry: &LogEntry) -> Result<()> {
        let line = serde_json::to_string(entry).map_err(|e| Error::serialization(e.to_string()))?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        writeln!(file, "{line}")?;
        Ok(())
    }

    /// Compact the log: rewrite it with only the current live entries.
    pub fn compact(&self) -> Result<()> {
        let state = self.state.lock();
        let tmp = self.path.with_extension("tmp");
        {
            let mut file = fs::File::create(&tmp)?;
            for (id, bytes) in state.iter() {
                let entry = LogEntry {
                    op: LogOp::Stash,
                    id: id.clone(),
                    data: Some(base64_encode(bytes)),
                };
                let line = serde_json::to_string(&entry)
                    .map_err(|e| Error::serialization(e.to_string()))?;
                writeln!(file, "{line}")?;
            }
        }
        fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

impl Trunk for DocStoreTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let entry = LogEntry {
            op: LogOp::Stash,
            id: id.to_string(),
            data: Some(base64_encode(bytes)),
        };
        self.append(&entry)?;
        self.state.lock().insert(id.to_string(), bytes.to_vec());
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.state.lock().get(id).cloned())
    }

    fn toss(&self, id: &str) -> Result<()> {
        let entry = LogEntry {
            op: LogOp::Toss,
            id: id.to_string(),
            data: None,
        };
        self.append(&entry)?;
        self.state.lock().remove(id);
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        Ok(self.state.lock().keys().cloned().collect())
    }

    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        let file = match fs::File::open(&self.path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(Error::Io(e)),
        };
        let reader = BufReader::new(file);
        let mut versions = Vec::new();
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: LogEntry =
                serde_json::from_str(&line).map_err(|e| Error::serialization(e.to_string()))?;
            if entry.id != id {
                continue;
            }
            if let LogOp::Stash = entry.op {
                if let Some(data) = entry.data {
                    versions.push(base64_decode(&data)?);
                }
            }
        }
        Ok(versions)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            supports_history: true,
            trunk_type: "docstore",
            ..Default::default()
        }
    }
}

fn base64_encode(data: &[u8]) -> String {
    // Simple base64 encoding without external dependency.
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(CHARS[((n >> 18) & 63) as usize] as char);
        out.push(CHARS[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(CHARS[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(CHARS[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn base64_decode(input: &str) -> Result<Vec<u8>> {
    const LUT: [u8; 128] = {
        let mut t = [255u8; 128];
        let mut i = 0u8;
        while i < 26 {
            t[(b'A' + i) as usize] = i;
            t[(b'a' + i) as usize] = i + 26;
            i += 1;
        }
        let mut i = 0u8;
        while i < 10 {
            t[(b'0' + i) as usize] = i + 52;
            i += 1;
        }
        t[b'+' as usize] = 62;
        t[b'/' as usize] = 63;
        t
    };

    let bytes: Vec<u8> = input.bytes().filter(|&b| b != b'=').collect();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    for chunk in bytes.chunks(4) {
        let vals: Vec<u8> = chunk
            .iter()
            .map(|&b| {
                if (b as usize) < 128 {
                    LUT[b as usize]
                } else {
                    255
                }
            })
            .collect();
        if vals.contains(&255) {
            return Err(Error::serialization("invalid base64"));
        }
        let n = (vals[0] as u32) << 18
            | (vals.get(1).copied().unwrap_or(0) as u32) << 12
            | (vals.get(2).copied().unwrap_or(0) as u32) << 6
            | (vals.get(3).copied().unwrap_or(0) as u32);
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    Ok(out)
}
