//! File-backed per-user portfolio store: one JSON file per user id in a directory.
//!
//! The fallback [`PortfolioRepository`] backend used when `TANTRA_DATABASE_URL` is unset (the SQL
//! backend is [`tantra_runtime_persistence::SqlxPortfolioStore`]; gap 0040). It mirrors
//! [`crate::ProfileStore`] — one JSON file per user id, a revision compare-and-swap, atomic
//! temp+rename+fsync writes, size/count caps and corrupt-file quarantine — because it is the same
//! kind of thing: a small per-user document owned by the request's `Caller`. User ids come from
//! bearer `token_id`s and are therefore untrusted: they are validated before they touch a path.
//!
//! All file I/O runs in `spawn_blocking`, never on a Tokio worker. Writers are serialized by an
//! async [`tokio::sync::Mutex`] held across the blocking call, which also bounds blocking writers
//! to one per store. The write time `at` is ignored: the file carries no timestamp.
//!
//! There is no cross-process file lock, so run **one `tantra serve` per portfolios directory**.

use std::fs;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use tantra_runtime_persistence::portfolios::{
    PortfolioDocument, PortfolioError, PortfolioRepository, Result, check_counts,
};

use crate::user_doc;

/// Largest serialized portfolio a user may store in a file, in bytes.
pub const MAX_PORTFOLIO_BYTES: usize = 2 * 1024 * 1024;

/// Directory of per-user portfolio files.
#[derive(Debug)]
pub struct FilePortfolioStore {
    dir: PathBuf,
    /// Serializes writers so the read-check-write of the revision is atomic in-process.
    write_lock: tokio::sync::Mutex<()>,
}

impl FilePortfolioStore {
    /// A store rooted at `dir`; the directory is created on first write.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            write_lock: tokio::sync::Mutex::new(()),
        }
    }

    fn path_for(&self, user_id: &str) -> Result<PathBuf> {
        user_doc::path_for(&self.dir, user_id).ok_or(PortfolioError::InvalidUserId)
    }
}

fn join_failure(e: tokio::task::JoinError) -> PortfolioError {
    PortfolioError::Io(std::io::Error::other(format!("portfolio task failed: {e}")))
}

#[async_trait::async_trait]
impl PortfolioRepository for FilePortfolioStore {
    async fn get(&self, user_id: &str) -> Result<PortfolioDocument> {
        let path = self.path_for(user_id)?;
        tokio::task::spawn_blocking(move || read_document(&path))
            .await
            .map_err(join_failure)?
    }

    async fn put(
        &self,
        user_id: &str,
        expected_revision: u64,
        new_document: PortfolioDocument,
        _at: DateTime<Utc>,
    ) -> Result<PortfolioDocument> {
        let path = self.path_for(user_id)?;
        let dir = self.dir.clone();
        let _guard = self.write_lock.lock().await;
        tokio::task::spawn_blocking(move || {
            write_checked(&dir, &path, expected_revision, new_document)
        })
        .await
        .map_err(join_failure)?
    }
}

/// The sync read-check-write of one `put`; callers hold the store's write lock.
fn write_checked(
    dir: &Path,
    path: &Path,
    expected_revision: u64,
    mut new_document: PortfolioDocument,
) -> Result<PortfolioDocument> {
    let stored = read_document(path)?;
    let current = stored.revision;
    if current != expected_revision {
        return Err(PortfolioError::RevisionConflict {
            expected: expected_revision,
            current,
        });
    }
    // Saving what is already stored (a debounced client re-sending) writes nothing.
    new_document.revision = current;
    if new_document == stored {
        return Ok(stored);
    }
    new_document.revision = current + 1;
    let bytes = encode_within_limits(&new_document)?;
    user_doc::create_dir_durable(dir)?;
    user_doc::write_atomic(path, &bytes)?;
    Ok(new_document)
}

/// Check the count limits, then serialize and check [`MAX_PORTFOLIO_BYTES`].
fn encode_within_limits(document: &PortfolioDocument) -> Result<Vec<u8>> {
    check_counts(document)?;
    let bytes = serde_json::to_vec_pretty(document)?;
    if bytes.len() > MAX_PORTFOLIO_BYTES {
        return Err(PortfolioError::TooLarge {
            what: format!("more than {MAX_PORTFOLIO_BYTES} bytes"),
        });
    }
    Ok(bytes)
}

/// Read the document at `path`; a missing file is the default portfolio. A file that is not
/// valid JSON for a portfolio is moved aside to `<name>.corrupt-<unix_ts>` and the user starts
/// over at revision 0, so one bad file cannot make every request for that user fail forever.
fn read_document(path: &Path) -> Result<PortfolioDocument> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(PortfolioDocument::default());
        }
        Err(e) => return Err(e.into()),
    };
    match serde_json::from_slice(&bytes) {
        Ok(document) => Ok(document),
        Err(e) => {
            user_doc::quarantine_corrupt(path, "portfolio", &e);
            Ok(PortfolioDocument::default())
        }
    }
}
