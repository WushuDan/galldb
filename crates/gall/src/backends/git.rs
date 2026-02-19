use crate::error::{Error, Result};
use crate::trunk::{require_collection_name, Trunk, TrunkCapabilities};
use git2::{Repository, Signature, Sort};
use parking_lot::Mutex;
use std::fs;
use std::path::PathBuf;
use tracing::warn;

/// Pluggable provider for git remote operations (push/pull).
pub trait GitProvider: Send + Sync {
    fn push(&self, repo: &Repository, remote_name: &str) -> Result<()>;
    fn pull(&self, repo: &Repository, remote_name: &str) -> Result<()>;
}

impl<T: GitProvider> GitProvider for std::sync::Arc<T> {
    fn push(&self, repo: &Repository, remote_name: &str) -> Result<()> {
        (**self).push(repo, remote_name)
    }
    fn pull(&self, repo: &Repository, remote_name: &str) -> Result<()> {
        (**self).pull(repo, remote_name)
    }
}

/// Default git provider using git2 remote operations.
pub struct DefaultGitProvider;

impl GitProvider for DefaultGitProvider {
    fn push(&self, repo: &Repository, remote_name: &str) -> Result<()> {
        let mut remote = repo
            .find_remote(remote_name)
            .map_err(|e| Error::storage(format!("git find remote '{remote_name}': {e}")))?;
        let head = repo
            .head()
            .map_err(|e| Error::storage(format!("git head: {e}")))?;
        let refspec = head
            .name()
            .ok_or_else(|| Error::storage("HEAD has no name"))?;
        remote
            .push(&[refspec], None)
            .map_err(|e| Error::storage(format!("git push: {e}")))?;
        Ok(())
    }

    fn pull(&self, repo: &Repository, remote_name: &str) -> Result<()> {
        let mut remote = repo
            .find_remote(remote_name)
            .map_err(|e| Error::storage(format!("git find remote '{remote_name}': {e}")))?;
        remote
            .fetch(&["refs/heads/*:refs/remotes/origin/*"], None, None)
            .map_err(|e| Error::storage(format!("git fetch: {e}")))?;

        // Fast-forward merge from the remote branch
        let fetch_head = repo
            .find_reference("FETCH_HEAD")
            .map_err(|e| Error::storage(format!("git FETCH_HEAD: {e}")))?;
        let commit = repo
            .reference_to_annotated_commit(&fetch_head)
            .map_err(|e| Error::storage(format!("git annotated commit: {e}")))?;
        let (analysis, _) = repo
            .merge_analysis(&[&commit])
            .map_err(|e| Error::storage(format!("git merge analysis: {e}")))?;

        if analysis.is_fast_forward() || analysis.is_normal() {
            let target = commit.id();
            let obj = repo
                .find_object(target, None)
                .map_err(|e| Error::storage(format!("git find object: {e}")))?;
            repo.checkout_tree(&obj, None)
                .map_err(|e| Error::storage(format!("git checkout: {e}")))?;
            if let Ok(mut head_ref) = repo.head() {
                head_ref
                    .set_target(target, "pull fast-forward")
                    .map_err(|e| Error::storage(format!("git set target: {e}")))?;
            }
        }
        Ok(())
    }
}

/// Configuration for remote git operations.
#[derive(Debug, Clone)]
pub struct GitRemoteConfig {
    /// Name of the remote (default: "origin").
    pub remote_name: String,
    /// Automatically push after each stash/toss commit.
    pub auto_push: bool,
}

impl Default for GitRemoteConfig {
    fn default() -> Self {
        Self {
            remote_name: "origin".to_string(),
            auto_push: false,
        }
    }
}

/// Git-backed trunk where each stash/toss creates a commit.
///
/// File layout: `{repo_path}/{collection}/{id}.gall`
///
/// History is exposed through the commit log — `crack_history_bytes`
/// walks commits in chronological order and collects the blob content
/// for the requested document at each revision.
pub struct GitTrunk {
    repo: Mutex<Repository>,
    repo_path: PathBuf,
    collection: String,
    author_name: String,
    author_email: String,
    remote_config: Option<GitRemoteConfig>,
    provider: Box<dyn GitProvider>,
}

impl GitTrunk {
    pub fn new(
        repo_path: impl Into<PathBuf>,
        collection: &str,
        author_name: impl Into<String>,
        author_email: impl Into<String>,
    ) -> Result<Self> {
        require_collection_name(collection)?;
        let repo_path = repo_path.into();
        let col_dir = repo_path.join(collection);
        fs::create_dir_all(&col_dir)?;

        let repo = if repo_path.join(".git").exists() {
            Repository::open(&repo_path)
        } else {
            Repository::init(&repo_path)
        }
        .map_err(|e| Error::storage(format!("git init/open: {e}")))?;

        Ok(Self {
            repo: Mutex::new(repo),
            repo_path,
            collection: collection.to_string(),
            author_name: author_name.into(),
            author_email: author_email.into(),
            remote_config: None,
            provider: Box::new(DefaultGitProvider),
        })
    }

    /// Configure remote operations on this trunk.
    pub fn with_remote(mut self, config: GitRemoteConfig) -> Self {
        self.remote_config = Some(config);
        self
    }

    /// Set a custom git provider for push/pull operations.
    pub fn with_provider(mut self, provider: impl GitProvider + 'static) -> Self {
        self.provider = Box::new(provider);
        self
    }

    /// Push commits to the configured remote.
    pub fn push(&self) -> Result<()> {
        let config = self
            .remote_config
            .as_ref()
            .ok_or_else(|| Error::storage("no remote configured"))?;
        let repo = self.repo.lock();
        self.provider.push(&repo, &config.remote_name)
    }

    /// Pull from the configured remote.
    pub fn pull(&self) -> Result<()> {
        let config = self
            .remote_config
            .as_ref()
            .ok_or_else(|| Error::storage("no remote configured"))?;
        let repo = self.repo.lock();
        self.provider.pull(&repo, &config.remote_name)
    }

    /// Auto-push if configured. Errors are logged but not propagated.
    fn auto_push(&self) {
        if let Some(ref config) = self.remote_config {
            if config.auto_push {
                let repo = self.repo.lock();
                if let Err(e) = self.provider.push(&repo, &config.remote_name) {
                    warn!(error = %e, "auto-push failed");
                }
            }
        }
    }

    fn file_path(&self, id: &str) -> PathBuf {
        let safe_id = id.replace(['/', '\\'], "_");
        self.repo_path
            .join(&self.collection)
            .join(format!("{safe_id}.gall"))
    }

    fn relative_path(&self, id: &str) -> String {
        let safe_id = id.replace(['/', '\\'], "_");
        format!("{}/{safe_id}.gall", self.collection)
    }

    fn stage_and_commit(&self, repo: &Repository, rel_path: &str, message: &str) -> Result<()> {
        let sig = Signature::now(&self.author_name, &self.author_email)
            .map_err(|e| Error::storage(format!("git signature: {e}")))?;

        let mut index = repo
            .index()
            .map_err(|e| Error::storage(format!("git index: {e}")))?;
        index
            .add_path(std::path::Path::new(rel_path))
            .map_err(|e| Error::storage(format!("git add: {e}")))?;
        index
            .write()
            .map_err(|e| Error::storage(format!("git index write: {e}")))?;

        let tree_oid = index
            .write_tree()
            .map_err(|e| Error::storage(format!("git write tree: {e}")))?;
        let tree = repo
            .find_tree(tree_oid)
            .map_err(|e| Error::storage(format!("git find tree: {e}")))?;

        let parent = repo.head().ok().and_then(|h| h.peel_to_commit().ok());
        let parents: Vec<&git2::Commit<'_>> = parent.iter().collect();

        repo.commit(Some("HEAD"), &sig, &sig, message, &tree, &parents)
            .map_err(|e| Error::storage(format!("git commit: {e}")))?;

        Ok(())
    }
}

impl Trunk for GitTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let path = self.file_path(id);
        fs::write(&path, bytes)?;

        {
            let repo = self.repo.lock();
            let rel = self.relative_path(id);
            self.stage_and_commit(&repo, &rel, &format!("stash: {id}"))?;
        }
        self.auto_push();
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let path = self.file_path(id);
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let path = self.file_path(id);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(Error::Io(e)),
        }

        {
            let repo = self.repo.lock();
            let rel = self.relative_path(id);

            let sig = Signature::now(&self.author_name, &self.author_email)
                .map_err(|e| Error::storage(format!("git signature: {e}")))?;

            let mut index = repo
                .index()
                .map_err(|e| Error::storage(format!("git index: {e}")))?;
            index
                .remove_path(std::path::Path::new(&rel))
                .map_err(|e| Error::storage(format!("git rm: {e}")))?;
            index
                .write()
                .map_err(|e| Error::storage(format!("git index write: {e}")))?;

            let tree_oid = index
                .write_tree()
                .map_err(|e| Error::storage(format!("git write tree: {e}")))?;
            let tree = repo
                .find_tree(tree_oid)
                .map_err(|e| Error::storage(format!("git find tree: {e}")))?;

            let parent = repo.head().ok().and_then(|h| h.peel_to_commit().ok());
            let parents: Vec<&git2::Commit<'_>> = parent.iter().collect();

            repo.commit(
                Some("HEAD"),
                &sig,
                &sig,
                &format!("toss: {id}"),
                &tree,
                &parents,
            )
            .map_err(|e| Error::storage(format!("git commit: {e}")))?;
        }
        self.auto_push();
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let col_dir = self.repo_path.join(&self.collection);
        let entries = match fs::read_dir(&col_dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(Error::Io(e)),
        };
        let mut ids = Vec::new();
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(stem) = name.strip_suffix(".gall") {
                ids.push(stem.to_string());
            }
        }
        Ok(ids)
    }

    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        let repo = self.repo.lock();
        let rel_path = self.relative_path(id);

        let head = match repo.head() {
            Ok(h) => h,
            Err(_) => return Ok(Vec::new()), // empty repo
        };
        let head_oid = head
            .target()
            .ok_or_else(|| Error::storage("HEAD has no target"))?;

        let mut revwalk = repo
            .revwalk()
            .map_err(|e| Error::storage(format!("revwalk: {e}")))?;
        revwalk
            .push(head_oid)
            .map_err(|e| Error::storage(format!("revwalk push: {e}")))?;
        revwalk
            .set_sorting(Sort::TOPOLOGICAL | Sort::REVERSE)
            .map_err(|e| Error::storage(format!("revwalk sort: {e}")))?;

        let mut versions = Vec::new();
        let mut last_blob_id: Option<git2::Oid> = None;

        for oid_result in revwalk {
            let oid = oid_result.map_err(|e| Error::storage(format!("revwalk iter: {e}")))?;
            let commit = repo
                .find_commit(oid)
                .map_err(|e| Error::storage(format!("find commit: {e}")))?;
            let tree = commit
                .tree()
                .map_err(|e| Error::storage(format!("commit tree: {e}")))?;

            match tree.get_path(std::path::Path::new(&rel_path)) {
                Ok(entry) => {
                    let blob_id = entry.id();
                    // Deduplicate consecutive identical blobs.
                    if last_blob_id == Some(blob_id) {
                        continue;
                    }
                    last_blob_id = Some(blob_id);

                    let blob = repo
                        .find_blob(blob_id)
                        .map_err(|e| Error::storage(format!("find blob: {e}")))?;
                    versions.push(blob.content().to_vec());
                }
                Err(_) => {
                    // File doesn't exist at this commit.
                    last_blob_id = None;
                }
            }
        }

        Ok(versions)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            supports_history: true,
            is_durable: true,
            trunk_type: "git",
            ..Default::default()
        }
    }
}
