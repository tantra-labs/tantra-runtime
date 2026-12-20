//! File-backed per-user research-dossier store: `<dir>/<user>/<dossier_id>.json` (gap 0041).
//!
//! The fallback [`ResearchDossierRepository`] backend used when `TANTRA_DATABASE_URL` is unset
//! (the SQL backend is [`tantra_runtime_persistence::SqlxDossierStore`]). Dossiers are immutable:
//! `insert` never overwrites. All file I/O runs in `spawn_blocking`; writers are serialized by an
//! async mutex. Run **one `tantra serve` per dossiers directory** (no cross-process lock).

use std::fs;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tantra_research::{DossierId, ResearchDossier};
use tantra_runtime_persistence::dossiers::{
    DossierError, DossierMeta, DossierServerCheck, MAX_DOSSIER_JSON_BYTES, MAX_DOSSIERS_PER_USER,
    MAX_LIST_LIMIT, ResearchDossierRepository, StoredDossier,
};
use tantra_runtime_persistence::portfolios::is_valid_user_id;

use tantra_runtime_engine::portfolio::user_doc;

type Result<T> = std::result::Result<T, DossierError>;

#[derive(Serialize, Deserialize)]
struct Record {
    dossier: ResearchDossier,
    check: DossierServerCheck,
    created_at: DateTime<Utc>,
}

/// Directory of per-user dossier files.
#[derive(Debug)]
pub struct FileDossierStore {
    dir: PathBuf,
    write_lock: tokio::sync::Mutex<()>,
}

impl FileDossierStore {
    /// A store rooted at `dir`; directories are created on first write.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            write_lock: tokio::sync::Mutex::new(()),
        }
    }

    fn user_dir(&self, user_id: &str) -> Result<PathBuf> {
        if !is_valid_user_id(user_id) {
            return Err(DossierError::InvalidUserId);
        }
        Ok(self.dir.join(user_id))
    }
}

fn join_failure(e: tokio::task::JoinError) -> DossierError {
    DossierError::Io(std::io::Error::other(format!("dossier task failed: {e}")))
}

fn file_in(user_dir: &Path, id: DossierId) -> PathBuf {
    user_dir.join(format!("{id}.json"))
}

fn json_files(user_dir: &Path) -> Result<Vec<PathBuf>> {
    let entries = match fs::read_dir(user_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut files = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "json") {
            files.push(path);
        }
    }
    Ok(files)
}

#[async_trait::async_trait]
impl ResearchDossierRepository for FileDossierStore {
    async fn insert(&self, user_id: &str, stored: &StoredDossier) -> Result<()> {
        let user_dir = self.user_dir(user_id)?;
        let root = self.dir.clone();
        let id = stored.dossier.dossier_id();
        let record = Record {
            dossier: stored.dossier.clone(),
            check: stored.check.clone(),
            created_at: stored.created_at,
        };
        let _guard = self.write_lock.lock().await;
        tokio::task::spawn_blocking(move || {
            let dossier_json = serde_json::to_string(&record.dossier)
                .map_err(|e| DossierError::Corrupt(e.to_string()))?;
            if dossier_json.len() > MAX_DOSSIER_JSON_BYTES {
                return Err(DossierError::TooLarge {
                    bytes: dossier_json.len(),
                    max: MAX_DOSSIER_JSON_BYTES,
                });
            }
            let bytes = serde_json::to_vec_pretty(&record)
                .map_err(|e| DossierError::Corrupt(e.to_string()))?;
            let path = file_in(&user_dir, id);
            if path.exists() {
                return Err(DossierError::AlreadyExists(id));
            }
            if json_files(&user_dir)?.len() >= MAX_DOSSIERS_PER_USER {
                return Err(DossierError::LimitReached {
                    max: MAX_DOSSIERS_PER_USER,
                });
            }
            user_doc::create_dir_durable(&root)?;
            user_doc::create_dir_durable(&user_dir)?;
            user_doc::write_atomic(&path, &bytes)?;
            Ok(())
        })
        .await
        .map_err(join_failure)?
    }

    async fn get(&self, user_id: &str, id: DossierId) -> Result<Option<StoredDossier>> {
        let path = file_in(&self.user_dir(user_id)?, id);
        tokio::task::spawn_blocking(move || {
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            let r: Record = serde_json::from_slice(&bytes)
                .map_err(|e| DossierError::Corrupt(format!("{}: {e}", path.display())))?;
            Ok(Some(StoredDossier {
                dossier: r.dossier,
                check: r.check,
                created_at: r.created_at,
            }))
        })
        .await
        .map_err(join_failure)?
    }

    async fn list(&self, user_id: &str, limit: usize) -> Result<Vec<DossierMeta>> {
        let user_dir = self.user_dir(user_id)?;
        let limit = limit.clamp(1, MAX_LIST_LIMIT);
        tokio::task::spawn_blocking(move || {
            let mut metas = Vec::new();
            for path in json_files(&user_dir)? {
                let parsed = fs::read(&path)
                    .map_err(|e| e.to_string())
                    .and_then(|b| serde_json::from_slice::<Record>(&b).map_err(|e| e.to_string()));
                match parsed {
                    Ok(r) => metas.push(DossierMeta {
                        dossier_id: r.dossier.dossier_id(),
                        use_case: r.dossier.use_case(),
                        claimed_status: r.dossier.receipt().status(),
                        server_status: r.check.status,
                        question: r.dossier.question().to_owned(),
                        created_at: r.created_at,
                    }),
                    Err(e) => tracing::warn!(path = %path.display(), error = %e, "skipping unreadable dossier file"),
                }
            }
            metas.sort_by(|a, b| {
                b.created_at
                    .cmp(&a.created_at)
                    .then_with(|| b.dossier_id.0.cmp(&a.dossier_id.0))
            });
            metas.truncate(limit);
            Ok(metas)
        })
        .await
        .map_err(join_failure)?
    }

    async fn update_check(
        &self,
        user_id: &str,
        id: DossierId,
        check: &DossierServerCheck,
    ) -> Result<Option<StoredDossier>> {
        let path = file_in(&self.user_dir(user_id)?, id);
        let check = check.clone();
        let _guard = self.write_lock.lock().await;
        tokio::task::spawn_blocking(move || {
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            let mut r: Record = serde_json::from_slice(&bytes)
                .map_err(|e| DossierError::Corrupt(format!("{}: {e}", path.display())))?;
            r.check = check;
            let out =
                serde_json::to_vec_pretty(&r).map_err(|e| DossierError::Corrupt(e.to_string()))?;
            user_doc::write_atomic(&path, &out)?;
            Ok(Some(StoredDossier {
                dossier: r.dossier,
                check: r.check,
                created_at: r.created_at,
            }))
        })
        .await
        .map_err(join_failure)?
    }
}
