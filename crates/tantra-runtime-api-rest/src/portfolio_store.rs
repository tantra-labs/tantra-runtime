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
    DEFAULT_PORTFOLIO_ID, MAX_PORTFOLIOS_PER_USER, PortfolioDocument, PortfolioError,
    PortfolioMeta, PortfolioRepository, Result, check_counts, is_valid_portfolio_id,
    is_valid_user_id,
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

    /// `<dir>/<user>.json` for the default portfolio, else `<dir>/<user>.<portfolio>.json`.
    fn file_for(&self, user_id: &str, portfolio_id: &str) -> Result<PathBuf> {
        if !is_valid_user_id(user_id) {
            return Err(PortfolioError::InvalidUserId);
        }
        if !is_valid_portfolio_id(portfolio_id) {
            return Err(PortfolioError::InvalidPortfolioId);
        }
        Ok(if portfolio_id == DEFAULT_PORTFOLIO_ID {
            self.dir.join(format!("{user_id}.json"))
        } else {
            self.dir.join(format!("{user_id}.{portfolio_id}.json"))
        })
    }
}

fn join_failure(e: tokio::task::JoinError) -> PortfolioError {
    PortfolioError::Io(std::io::Error::other(format!("portfolio task failed: {e}")))
}

#[async_trait::async_trait]
impl PortfolioRepository for FilePortfolioStore {
    async fn get(&self, user_id: &str, portfolio_id: &str) -> Result<PortfolioDocument> {
        let path = self.file_for(user_id, portfolio_id)?;
        tokio::task::spawn_blocking(move || read_document(&path))
            .await
            .map_err(join_failure)?
    }

    async fn put(
        &self,
        user_id: &str,
        portfolio_id: &str,
        expected_revision: u64,
        new_document: PortfolioDocument,
        _at: DateTime<Utc>,
    ) -> Result<PortfolioDocument> {
        let path = self.file_for(user_id, portfolio_id)?;
        let dir = self.dir.clone();
        let user = user_id.to_owned();
        let _guard = self.write_lock.lock().await;
        tokio::task::spawn_blocking(move || {
            if !path.exists() && list_metas(&dir, &user)?.len() >= MAX_PORTFOLIOS_PER_USER {
                return Err(PortfolioError::TooLarge {
                    what: format!("more than {MAX_PORTFOLIOS_PER_USER} portfolios"),
                });
            }
            write_checked(&dir, &path, expected_revision, new_document)
        })
        .await
        .map_err(join_failure)?
    }

    async fn list(&self, user_id: &str) -> Result<Vec<PortfolioMeta>> {
        if !is_valid_user_id(user_id) {
            return Err(PortfolioError::InvalidUserId);
        }
        let dir = self.dir.clone();
        let user = user_id.to_owned();
        tokio::task::spawn_blocking(move || list_metas(&dir, &user))
            .await
            .map_err(join_failure)?
    }

    async fn delete(
        &self,
        user_id: &str,
        portfolio_id: &str,
        expected_revision: u64,
    ) -> Result<()> {
        let path = self.file_for(user_id, portfolio_id)?;
        let _guard = self.write_lock.lock().await;
        tokio::task::spawn_blocking(move || {
            if !path.exists() {
                return Err(PortfolioError::NotFound);
            }
            let current = read_document(&path)?.revision;
            if current != expected_revision {
                return Err(PortfolioError::RevisionConflict {
                    expected: expected_revision,
                    current,
                });
            }
            match fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(PortfolioError::NotFound),
                Err(e) => Err(e.into()),
            }
        })
        .await
        .map_err(join_failure)?
    }
}

/// The portfolio id a file name stands for under `user`, if it belongs to `user`.
fn portfolio_id_of_file(user: &str, file_name: &str) -> Option<String> {
    let stem = file_name.strip_suffix(".json")?;
    if stem == user {
        return Some(DEFAULT_PORTFOLIO_ID.to_owned());
    }
    let id = stem.strip_prefix(user)?.strip_prefix('.')?;
    (is_valid_portfolio_id(id) && id != DEFAULT_PORTFOLIO_ID).then(|| id.to_owned())
}

/// The user's stored portfolios, sorted by id; a missing directory is empty and corrupt files
/// are skipped.
fn list_metas(dir: &Path, user: &str) -> Result<Vec<PortfolioMeta>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut metas = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(portfolio_id) = name.to_str().and_then(|n| portfolio_id_of_file(user, n)) else {
            continue;
        };
        let Ok(bytes) = fs::read(entry.path()) else {
            continue;
        };
        let Ok(doc) = serde_json::from_slice::<PortfolioDocument>(&bytes) else {
            continue;
        };
        metas.push(PortfolioMeta {
            portfolio_id,
            revision: doc.revision,
            base_currency: doc.base_currency,
            name: doc.meta.name,
            workspace_id: doc.meta.workspace_id,
        });
    }
    metas.sort_by(|a, b| a.portfolio_id.cmp(&b.portfolio_id));
    Ok(metas)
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
