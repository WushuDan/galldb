use crate::error::{Error, Result};
use crate::metrics::{BranchStats, BranchStatsAtomic};
use crate::sync::branch::{Branch, BranchCapabilities};
use crate::sync::leaf::Leaf;
use chrono::{DateTime, Utc};
use reqwest::blocking::Client;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::marker::PhantomData;

/// HTTP branch for syncing with a remote gall-canopy server.
///
/// Client-only — the server is gall-canopy's responsibility.
///
/// Expected server endpoints:
/// - `POST   /bark/{tree}/push`          — push a single leaf
/// - `POST   /bark/{tree}/push-batch`    — push many leaves
/// - `DELETE /bark/{tree}/{id}`          — delete a document
/// - `POST   /bark/{tree}/delete-batch`  — delete many documents
/// - `GET    /bark/{tree}/export`        — full export
/// - `GET    /bark/{tree}/export?since=` — delta export
pub struct HttpBranch<T> {
    client: Client,
    base_url: String,
    tree_name: String,
    stats: BranchStatsAtomic,
    _marker: PhantomData<T>,
}

impl<T> HttpBranch<T> {
    pub fn new(base_url: impl Into<String>, tree_name: impl Into<String>) -> Self {
        Self {
            client: Client::new(),
            base_url: base_url.into().trim_end_matches('/').to_string(),
            tree_name: tree_name.into(),
            stats: BranchStatsAtomic::default(),
            _marker: PhantomData,
        }
    }

    /// The push endpoint URL.
    pub fn push_url(&self) -> String {
        format!("{}/bark/{}/push", self.base_url, self.tree_name)
    }

    /// The batch push endpoint URL.
    pub fn push_batch_url(&self) -> String {
        format!("{}/bark/{}/push-batch", self.base_url, self.tree_name)
    }

    /// The delete endpoint URL for a given document ID.
    pub fn delete_url(&self, id: &str) -> String {
        format!("{}/bark/{}/{}", self.base_url, self.tree_name, id)
    }

    /// The batch delete endpoint URL.
    pub fn delete_batch_url(&self) -> String {
        format!("{}/bark/{}/delete-batch", self.base_url, self.tree_name)
    }

    /// The export endpoint URL (optionally with a `since` query parameter).
    pub fn export_url(&self, since: Option<DateTime<Utc>>) -> String {
        match since {
            Some(ts) => format!(
                "{}/bark/{}/export?since={}",
                self.base_url,
                self.tree_name,
                ts.to_rfc3339()
            ),
            None => format!("{}/bark/{}/export", self.base_url, self.tree_name),
        }
    }
}

impl<T> Branch<T> for HttpBranch<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn try_push(&self, leaf: &Leaf<T>) -> Result<()> {
        let resp = self
            .client
            .post(self.push_url())
            .json(leaf)
            .send()
            .map_err(|e| Error::sync(format!("HTTP push failed: {e}")))?;

        if !resp.status().is_success() {
            self.stats.inc_error();
            return Err(Error::sync(format!("HTTP push returned {}", resp.status())));
        }
        self.stats.inc_pushed();
        Ok(())
    }

    fn try_push_batch(&self, leaves: &[Leaf<T>]) -> Result<()> {
        if leaves.is_empty() {
            return Ok(());
        }
        if leaves.len() == 1 {
            return self.try_push(&leaves[0]);
        }

        let resp = self
            .client
            .post(self.push_batch_url())
            .json(leaves)
            .send()
            .map_err(|e| Error::sync(format!("HTTP push_batch failed: {e}")))?;

        if !resp.status().is_success() {
            self.stats.inc_error();
            return Err(Error::sync(format!(
                "HTTP push_batch returned {}",
                resp.status()
            )));
        }

        self.stats.inc_pushed_by(leaves.len() as u64);
        self.stats.inc_batch_push();
        Ok(())
    }

    fn try_delete(&self, id: &str) -> Result<()> {
        let resp = self
            .client
            .delete(self.delete_url(id))
            .send()
            .map_err(|e| Error::sync(format!("HTTP delete failed: {e}")))?;

        if !resp.status().is_success() {
            self.stats.inc_error();
            return Err(Error::sync(format!(
                "HTTP delete returned {}",
                resp.status()
            )));
        }
        self.stats.inc_pushed();
        Ok(())
    }

    fn try_delete_batch(&self, ids: &[String]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        if ids.len() == 1 {
            return self.try_delete(&ids[0]);
        }

        let resp = self
            .client
            .post(self.delete_batch_url())
            .json(ids)
            .send()
            .map_err(|e| Error::sync(format!("HTTP delete_batch failed: {e}")))?;

        if !resp.status().is_success() {
            self.stats.inc_error();
            return Err(Error::sync(format!(
                "HTTP delete_batch returned {}",
                resp.status()
            )));
        }

        self.stats.inc_pushed_by(ids.len() as u64);
        self.stats.inc_batch_delete();
        Ok(())
    }

    fn shake(&self) -> Result<Vec<Leaf<T>>> {
        let resp = self
            .client
            .get(self.export_url(None))
            .send()
            .map_err(|e| Error::sync(format!("HTTP shake failed: {e}")))?;

        if !resp.status().is_success() {
            self.stats.inc_error();
            return Err(Error::sync(format!(
                "HTTP shake returned {}",
                resp.status()
            )));
        }

        let leaves: Vec<Leaf<T>> = resp
            .json()
            .map_err(|e| Error::sync(format!("HTTP shake parse failed: {e}")))?;
        Ok(leaves)
    }

    fn shake_since(&self, since: DateTime<Utc>) -> Result<Vec<Leaf<T>>> {
        let resp = self
            .client
            .get(self.export_url(Some(since)))
            .send()
            .map_err(|e| Error::sync(format!("HTTP shake_since failed: {e}")))?;

        if !resp.status().is_success() {
            self.stats.inc_error();
            return Err(Error::sync(format!(
                "HTTP shake_since returned {}",
                resp.status()
            )));
        }

        let leaves: Vec<Leaf<T>> = resp
            .json()
            .map_err(|e| Error::sync(format!("HTTP shake_since parse failed: {e}")))?;
        Ok(leaves)
    }

    fn stats(&self) -> BranchStats {
        self.stats.snapshot()
    }

    fn capabilities(&self) -> BranchCapabilities {
        BranchCapabilities {
            supports_delta_sync: true,
            supports_batch_flush: true,
            is_durable: true,
            branch_type: "Http",
        }
    }
}
