#[allow(unused_imports)]
use crate::error::Error;
use crate::error::Result;
use crate::middleware::{BytesRoot, RootCtx};

/// Abstraction over AEAD encryption algorithms.
pub trait EncryptionProvider: Send + Sync {
    fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>>;
    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>>;
    fn name(&self) -> &str;
}

/// AES-256-GCM AEAD encryption. Available when the `encryption` feature is
/// enabled.
///
/// The encrypted output format is `nonce (12 bytes) || ciphertext+tag`.
#[cfg(feature = "encryption")]
pub struct AesGcmProvider {
    key: aes_gcm::aead::generic_array::GenericArray<u8, aes_gcm::aead::consts::U32>,
}

#[cfg(feature = "encryption")]
impl AesGcmProvider {
    /// Create a provider from a raw 32-byte key.
    pub fn from_key(key: [u8; 32]) -> Self {
        Self { key: key.into() }
    }

    /// Derive a key from a password using Argon2id.
    pub fn from_password(password: &[u8], salt: &[u8]) -> Result<Self> {
        use argon2::Argon2;

        let mut key = [0u8; 32];
        Argon2::default()
            .hash_password_into(password, salt, &mut key)
            .map_err(|e| Error::middleware(format!("argon2 KDF: {e}")))?;
        Ok(Self::from_key(key))
    }
}

#[cfg(feature = "encryption")]
impl EncryptionProvider for AesGcmProvider {
    fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>> {
        use aes_gcm::aead::Aead;
        use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
        use rand::RngCore;

        let cipher = Aes256Gcm::new(&self.key);
        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let ciphertext = cipher
            .encrypt(nonce, data)
            .map_err(|e| Error::middleware(format!("AES-GCM encrypt: {e}")))?;

        let mut out = Vec::with_capacity(12 + ciphertext.len());
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }

    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>> {
        use aes_gcm::aead::Aead;
        use aes_gcm::{Aes256Gcm, KeyInit, Nonce};

        if data.len() < 12 {
            return Err(Error::middleware("AES-GCM: data too short for nonce"));
        }

        let (nonce_bytes, ciphertext) = data.split_at(12);
        let cipher = Aes256Gcm::new(&self.key);
        let nonce = Nonce::from_slice(nonce_bytes);

        cipher
            .decrypt(nonce, ciphertext)
            .map_err(|e| Error::middleware(format!("AES-GCM decrypt: {e}")))
    }

    fn name(&self) -> &str {
        "aes-256-gcm"
    }
}

/// A [`BytesRoot`] that encrypts on stash and decrypts on crack.
///
/// Runs at sequence **200** by default — after compression (100) so
/// data is compressed before it is encrypted.
pub struct EncryptionRoot {
    provider: Box<dyn EncryptionProvider>,
    seq: i32,
}

impl EncryptionRoot {
    pub fn new(provider: impl EncryptionProvider + 'static) -> Self {
        Self {
            provider: Box::new(provider),
            seq: 200,
        }
    }

    pub fn with_sequence(mut self, seq: i32) -> Self {
        self.seq = seq;
        self
    }
}

impl BytesRoot for EncryptionRoot {
    fn name(&self) -> &str {
        "encryption"
    }

    fn sequence(&self) -> i32 {
        self.seq
    }

    fn on_stash(&self, data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        self.provider.encrypt(&data)
    }

    fn on_crack(&self, data: Vec<u8>, _ctx: &mut RootCtx) -> Result<Vec<u8>> {
        self.provider.decrypt(&data)
    }

    fn signature(&self) -> crate::middleware::RootSignature {
        crate::middleware::RootSignature {
            name: "encryption".to_string(),
            sequence: self.seq,
            description: "Encrypts on stash, decrypts on crack".to_string(),
            parameters: vec![("provider".to_string(), self.provider.name().to_string())],
        }
    }
}
