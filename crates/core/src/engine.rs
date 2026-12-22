use crate::config::{AppPaths, validate_http_url};
use crate::db::Database;
use crate::debrid;
use crate::models::{
    AddDownloadParams, ChunkState, ConflictPolicy, DaemonEvent, DebridConfig, DebridProvider,
    DownloadHeaders, DownloadKind, DownloadRecord, DownloadSnapshot, DownloadStatus, GrabbedLink,
    PostQueueAction, PrivacyConfig, PrivacyMode, ProbeResult, ScheduleConfig, Settings,
    VaultRecord, VaultSnapshot,
};
use crate::mounts::{self, MountRoot, MountWatcher};
use crate::throttle::BandwidthLimiter;
use crate::vault;
use crate::ytdlp;
use anyhow::{Context, Result, anyhow};
use chrono::{Local, Timelike, Utc};
use futures_util::StreamExt;
use reqwest::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, COOKIE, ETAG,
    IF_RANGE, LAST_MODIFIED, RANGE, REFERER, USER_AGENT,
};
use reqwest::{Client, StatusCode};
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock, broadcast, watch};
use tracing::{error, info, warn};
use url::Url;
use uuid::Uuid;

const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const MIN_MULTI_CONN_SIZE: u64 = 512 * 1024; // 512 KiB
const MIN_STEAL_BYTES: u64 = 512 * 1024; // Steal half of a chunk if >= 512 KiB remains
const MAX_RETRY_ATTEMPTS: usize = 3;
const RETRY_BACKOFF_SECS: [u64; 3] = [1, 3, 6];

struct LiveMetrics {
    downloaded: AtomicU64,
    total_override: AtomicU64,
    active_chunks: AtomicU32,
    speed_bps: AtomicU64,
    cancel_flag: AtomicBool,
    delete_on_cancel: AtomicBool,
    cancel_tx: watch::Sender<bool>,
    /// A worker is still running, possibly winding down after a pause: do not start another one.
    running: AtomicBool,
}

struct DownloadEntry {
    record: DownloadRecord,
    metrics: Arc<LiveMetrics>,
}

pub struct DownloadEngine {
    db: Arc<Database>,
    client: RwLock<Client>,
    limiter: Arc<BandwidthLimiter>,
    settings: RwLock<Settings>,
    post_queue_action: RwLock<PostQueueAction>,
    master_key: RwLock<Option<[u8; 32]>>,
    /// Serializes long Vault operations (encryption, rotation, unlock).
    vault_op_lock: Mutex<()>,
    /// Held briefly around every settings read-modify-write, so that no writer can put a stale
    /// Master salt back. Lock order: `vault_op_lock`, then this one.
    settings_write_lock: Mutex<()>,
    /// `boot_time_secs` of the last Vault use, for the automatic lock.
    vault_last_used: AtomicI64,
    /// The screen was locked while downloads were running: lock the Vault when they finish.
    vault_lock_pending: AtomicBool,
    /// Every encrypted mount point ever used: when nothing is mounted there it is a locked vault,
    /// not an ordinary folder.
    known_vault_mounts: std::sync::Mutex<HashSet<PathBuf>>,
    /// Mounts released on request: not touched again until they have been locked and reopened.
    released_mounts: std::sync::Mutex<HashSet<PathBuf>>,
    mounts_recheck: AtomicBool,
    stopped: AtomicBool,
    file_passwords: Mutex<HashMap<Uuid, String>>,
    entries: Mutex<HashMap<Uuid, DownloadEntry>>,
    events_tx: broadcast::Sender<DaemonEvent>,
    schedule_notify: tokio::sync::Notify,
}

/// Seconds since boot, suspend included: a laptop left asleep counts as unused.
fn boot_time_secs() -> i64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec.
    unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) };
    ts.tv_sec
}

const VAULT_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(2);
const VAULT_CHECKPOINT_BYTES: u64 = 32 * 1024 * 1024;

const FILE_PASSWORD_MISSING: &str =
    "Password dedicata richiesta: dopo un riavvio va inserita di nuovo per proteggere questo file";

fn build_http_client(proxy_url: Option<&str>) -> Result<Client> {
    let mut builder = Client::builder()
        .redirect(reqwest::redirect::Policy::limited(15))
        .connect_timeout(Duration::from_secs(20))
        .pool_max_idle_per_host(16);

    if let Some(proxy_str) = proxy_url.filter(|s| !s.trim().is_empty()) {
        let proxy = reqwest::Proxy::all(proxy_str)
            .with_context(|| format!("Invalid proxy URL: {proxy_str}"))?;
        builder = builder.proxy(proxy);
    }

    builder.build().context("Failed to create HTTP client")
}

/// Completes the vault renames journaled by a committed Master rotation. Returns the vault files
/// whose rename is still pending (e.g. disconnected drive); their journal entries are kept.
fn complete_pending_vault_renames(db: &Database) -> Result<HashSet<PathBuf>> {
    let mut still_pending = HashSet::new();
    for (src, dst) in db.list_pending_vault_renames()? {
        if src.exists() {
            if let Err(e) = std::fs::rename(&src, &dst) {
                warn!(
                    "Failed to finalize committed vault rotation {}: {}",
                    src.display(),
                    e
                );
                still_pending.insert(dst);
                continue;
            }
            if let Some(parent) = dst.parent()
                && let Ok(dir) = std::fs::File::open(parent)
            {
                let _ = dir.sync_all();
            }
            info!("Completed committed vault rotation -> {}", dst.display());
        } else if !dst.exists() {
            warn!(
                "Pending vault rotation deferred (drive disconnected?): {} -> {}",
                src.display(),
                dst.display()
            );
            still_pending.insert(dst);
            continue;
        }
        db.remove_pending_vault_rename(&src)?;
    }
    Ok(still_pending)
}

impl DownloadEngine {
    pub fn new(paths: &AppPaths) -> Result<Arc<Self>> {
        paths.ensure_dirs()?;
        let db = Arc::new(Database::open(&paths.db_path)?);
        db.recover_interrupted()?;

        // Crash recovery for interrupted Master Passphrase rotation:
        // 1. Complete the renames journaled in SQLite together with the new Master credentials.
        // 2. Delete any other `.cachyvault.reenc` (crash BEFORE the commit). Skipped entirely if
        //    the journal cannot be read: a journaled `.reenc` is the only valid copy of its item.
        match complete_pending_vault_renames(&db) {
            Ok(still_pending) => {
                for item in db.list_vault_items().unwrap_or_default() {
                    let reenc_path = item.vault_path.with_extension("cachyvault.reenc");
                    if item.content_encrypted
                        && reenc_path.exists()
                        && !still_pending.contains(&item.vault_path)
                    {
                        warn!(
                            "Removing uncommitted orphaned vault temp file {}",
                            reenc_path.display()
                        );
                        let _ = std::fs::remove_file(&reenc_path);
                    }
                }
            }
            Err(e) => warn!("Cannot read pending vault renames, skipping cleanup: {e}"),
        }

        let settings = db.load_settings(paths)?;
        let known_vault_mounts: HashSet<PathBuf> =
            db.list_known_vault_mounts()?.into_iter().collect();
        // Never create folders where a locked vault would be mounted
        if !known_vault_mounts
            .iter()
            .any(|m| mounts::resolve(&settings.partials_dir).starts_with(m))
        {
            std::fs::create_dir_all(&settings.partials_dir)?;
        }

        let client = build_http_client(settings.proxy_url.as_deref())
            .or_else(|_| build_http_client(None))?;

        let limiter = Arc::new(BandwidthLimiter::new(settings.speed_limit_bps));
        let (events_tx, _) = broadcast::channel(256);

        let existing = db.list_downloads()?;
        let mut map = HashMap::new();
        for rec in existing {
            let (tx, _) = watch::channel(false);
            let metrics = Arc::new(LiveMetrics {
                downloaded: AtomicU64::new(rec.downloaded_bytes),
                total_override: AtomicU64::new(rec.total_size.unwrap_or(0)),
                active_chunks: AtomicU32::new(0),
                speed_bps: AtomicU64::new(0),
                cancel_flag: AtomicBool::new(false),
                delete_on_cancel: AtomicBool::new(false),
                cancel_tx: tx,
                running: AtomicBool::new(false),
            });
            map.insert(
                rec.id,
                DownloadEntry {
                    record: rec,
                    metrics,
                },
            );
        }

        let engine = Arc::new(Self {
            db,
            client: RwLock::new(client),
            limiter,
            settings: RwLock::new(settings),
            post_queue_action: RwLock::new(PostQueueAction::None),
            master_key: RwLock::new(None),
            vault_op_lock: Mutex::new(()),
            settings_write_lock: Mutex::new(()),
            vault_last_used: AtomicI64::new(boot_time_secs()),
            vault_lock_pending: AtomicBool::new(false),
            known_vault_mounts: std::sync::Mutex::new(known_vault_mounts),
            released_mounts: std::sync::Mutex::new(HashSet::new()),
            mounts_recheck: AtomicBool::new(true),
            stopped: AtomicBool::new(false),
            file_passwords: Mutex::new(HashMap::new()),
            entries: Mutex::new(map),
            events_tx,
            schedule_notify: tokio::sync::Notify::new(),
        });

        // Background ticker: computes speed, pushes snapshots every 250ms, and schedules queued items
        let eng_tick = Arc::clone(&engine);
        tokio::spawn(async move {
            eng_tick.monitor_loop().await;
        });

        Ok(engine)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<DaemonEvent> {
        self.events_tx.subscribe()
    }

    pub fn emit_event(&self, ev: DaemonEvent) {
        let _ = self.events_tx.send(ev);
    }

    pub async fn get_settings(&self) -> Settings {
        self.settings.read().await.clone()
    }

    pub async fn get_post_queue_action(&self) -> PostQueueAction {
        *self.post_queue_action.read().await
    }

    pub async fn set_post_queue_action(&self, action: PostQueueAction) {
        *self.post_queue_action.write().await = action;
        self.emit_event(DaemonEvent::PostQueueActionUpdated { action });
    }

    pub async fn set_priority(&self, id: Uuid, delta: i32) -> Result<()> {
        let mut entries = self.entries.lock().await;
        if let Some(entry) = entries.get_mut(&id) {
            entry.record.priority = entry.record.priority.saturating_add(delta).clamp(-100, 100);
            self.db.upsert_download(&entry.record)?;
        }
        Ok(())
    }

    pub async fn update_settings(&self, mut new_settings: Settings) -> Result<()> {
        for dir in [&new_settings.default_download_dir].into_iter().chain(
            new_settings
                .categories
                .iter()
                .filter_map(|c| c.dest_dir.as_ref()),
        ) {
            let _ = self.vault_containing(&mounts::resolve(dir));
        }
        if self
            .vault_containing(&mounts::resolve(&new_settings.partials_dir))
            .is_none()
        {
            std::fs::create_dir_all(&new_settings.partials_dir)?;
        }
        let new_client = build_http_client(new_settings.proxy_url.as_deref())?;
        let _settings_guard = self.settings_write_lock.lock().await;
        // Privacy config can only be mutated via set_privacy_mode (requires Master Passphrase)
        new_settings.privacy = self.settings.read().await.privacy.clone();
        self.db.save_settings(&new_settings)?;
        self.limiter.set_limit(new_settings.speed_limit_bps);
        *self.client.write().await = new_client;
        *self.settings.write().await = new_settings.clone();
        self.emit_event(DaemonEvent::SettingsUpdated {
            settings: new_settings,
        });
        Ok(())
    }

    pub async fn is_privacy_unlocked(&self) -> bool {
        self.master_key.read().await.is_some()
    }

    pub async fn set_privacy_mode(
        &self,
        mode: PrivacyMode,
        passphrase: String,
        unlock_existing_vault: bool,
    ) -> Result<()> {
        let _vault_guard = self.vault_op_lock.lock().await;
        let mut settings = self.settings.read().await.clone();
        let has_master =
            settings.privacy.master_salt.is_some() && settings.privacy.master_verifier.is_some();

        if has_master {
            let salt = settings.privacy.master_salt.as_deref().unwrap();
            let verifier = settings.privacy.master_verifier.as_deref().unwrap();
            let iters = settings
                .privacy
                .pbkdf2_iterations
                .unwrap_or(vault::PBKDF2_ITERATIONS_LEGACY);
            let key =
                vault::verify_master_passphrase_with_iters(&passphrase, salt, verifier, iters)
                    .map_err(|_| anyhow!("Master Passphrase non valida"))?;
            *self.master_key.write().await = Some(key);
        } else if mode != PrivacyMode::Off {
            let (salt_hex, verifier_hex, key) = vault::init_master_passphrase(&passphrase)?;
            settings.privacy.master_salt = Some(salt_hex);
            settings.privacy.master_verifier = Some(verifier_hex);
            settings.privacy.pbkdf2_iterations = Some(vault::PBKDF2_ITERATIONS_OWASP);
            *self.master_key.write().await = Some(key);
        }

        self.touch_vault();
        settings.privacy.mode = mode;
        self.save_privacy_config(settings.privacy).await?;

        if mode == PrivacyMode::Off && unlock_existing_vault {
            let _ = self.unlock_all_vault_locked().await;
        }

        self.emit_vault_updated().await;
        Ok(())
    }

    /// Persists only the privacy section, on top of the latest settings.
    async fn save_privacy_config(&self, privacy: PrivacyConfig) -> Result<()> {
        let _settings_guard = self.settings_write_lock.lock().await;
        let mut settings = self.settings.read().await.clone();
        settings.privacy = privacy;
        self.db.save_settings(&settings)?;
        *self.settings.write().await = settings.clone();
        self.emit_event(DaemonEvent::SettingsUpdated { settings });
        Ok(())
    }

    pub async fn change_master_passphrase(
        &self,
        current_passphrase: String,
        new_passphrase: String,
    ) -> Result<usize> {
        let _vault_guard = self.vault_op_lock.lock().await;
        if new_passphrase.is_empty() {
            return Err(anyhow!("La nuova Master Passphrase non può essere vuota"));
        }

        let settings = self.settings.read().await.clone();
        let (old_salt, old_verifier) = match (
            &settings.privacy.master_salt,
            &settings.privacy.master_verifier,
        ) {
            (Some(s), Some(v)) => (s.as_str(), v.as_str()),
            _ => return Err(anyhow!("Nessuna Master Passphrase configurata")),
        };

        let old_iters = settings
            .privacy
            .pbkdf2_iterations
            .unwrap_or(vault::PBKDF2_ITERATIONS_LEGACY);
        let old_key = vault::verify_master_passphrase_with_iters(
            &current_passphrase,
            old_salt,
            old_verifier,
            old_iters,
        )
        .map_err(|_| anyhow!("Master Passphrase attuale non valida"))?;

        let (new_salt_hex, new_verifier_hex, new_key) =
            vault::init_master_passphrase(&new_passphrase)?;

        // Phase 1: Re-encrypt all Master-protected vault files to temporary files in RAM streaming
        // (zero plaintext on disk) without modifying original files or SQLite yet.
        // If ANY encrypted vault file is missing (e.g. disconnected drive), abort immediately!
        // Renames left pending by a previous rotation come first: their `.reenc` is the only
        // valid copy and Phase 1 would overwrite it.
        if let Some(path) = complete_pending_vault_renames(&self.db)?.iter().next() {
            return Err(anyhow!(
                "Un cambio Master precedente è ancora in sospeso per {}: collega il disco e riprova",
                path.display()
            ));
        }
        let items = self.db.list_vault_items()?;
        let mut staged_renames: Vec<(PathBuf, PathBuf)> = Vec::new();
        let mut updated_records: Vec<VaultRecord> = Vec::new();

        for mut item in items {
            if item.uses_file_password {
                continue;
            }
            if item.content_encrypted && !item.vault_path.exists() {
                for (tmp, _) in &staged_renames {
                    let _ = tokio::fs::remove_file(tmp).await;
                }
                return Err(anyhow!(
                    "File Vault non raggiungibile: {} (collega il disco prima di cambiare Master)",
                    item.vault_path.display()
                ));
            }
            let meta = vault::decrypt_metadata(&old_key, &item.nonce_hex, &item.meta_cipher_hex)
                .with_context(|| {
                    format!(
                        "Impossibile decifrare metadati Vault {}",
                        item.vault_path.display()
                    )
                })?;

            if item.content_encrypted {
                let tmp_enc = item.vault_path.with_extension("cachyvault.reenc");
                let src = item.vault_path.clone();
                let te = tmp_enc.clone();
                let res = tokio::task::spawn_blocking(move || {
                    vault::reencrypt_file_streaming(&src, &te, &old_key, &new_key)
                })
                .await
                .map_err(|e| anyhow!("Re-encryption task failed: {e}"))?;

                if let Err(e) = res {
                    for (tmp, _) in &staged_renames {
                        let _ = tokio::fs::remove_file(tmp).await;
                    }
                    let _ = tokio::fs::remove_file(&tmp_enc).await;
                    return Err(e);
                }
                staged_renames.push((tmp_enc, item.vault_path.clone()));
            }

            let (new_nonce_hex, new_meta_cipher_hex) = vault::encrypt_metadata(&new_key, &meta)?;
            item.nonce_hex = new_nonce_hex;
            item.meta_cipher_hex = new_meta_cipher_hex;
            updated_records.push(item);
        }

        let migrated = updated_records.len();
        {
            let _settings_guard = self.settings_write_lock.lock().await;
            // Start from the latest settings: they may have changed during Phase 1.
            let mut settings = self.settings.read().await.clone();
            settings.privacy.master_salt = Some(new_salt_hex);
            settings.privacy.master_verifier = Some(new_verifier_hex);
            settings.privacy.pbkdf2_iterations = Some(vault::PBKDF2_ITERATIONS_OWASP);

            // Phase 2: Commit new Master credentials + all Vault metadata + rename journal in one SQLite tx
            if let Err(e) =
                self.db
                    .commit_master_rotation(&settings, &updated_records, &staged_renames)
            {
                for (tmp, _) in &staged_renames {
                    let _ = tokio::fs::remove_file(tmp).await;
                }
                return Err(e);
            }

            // Update in-memory Master key and settings IMMEDIATELY after SQLite commit so
            // subsequent settings saves can never overwrite the DB with the old salt!
            *self.master_key.write().await = Some(new_key);
            self.touch_vault();
            *self.settings.write().await = settings.clone();
            self.emit_event(DaemonEvent::SettingsUpdated { settings });
        }

        // Phase 3: Atomically replace each .cachyvault file. The new Master is already in force, so
        // a failure here is not an error: the journal keeps the rename for the next attempt.
        match complete_pending_vault_renames(&self.db) {
            Ok(pending) if pending.is_empty() => {}
            Ok(pending) => warn!("{} vault rename(s) still pending", pending.len()),
            Err(e) => warn!("Vault renames postponed: {e}"),
        }

        self.emit_vault_updated().await;
        Ok(migrated)
    }

    pub async fn reset_master_passphrase(
        &self,
        current_passphrase: String,
        unlock_existing_vault: bool,
    ) -> Result<usize> {
        let _vault_guard = self.vault_op_lock.lock().await;
        let mut settings = self.settings.read().await.clone();
        let (salt, verifier) = match (
            &settings.privacy.master_salt,
            &settings.privacy.master_verifier,
        ) {
            (Some(s), Some(v)) => (s.as_str(), v.as_str()),
            _ => return Err(anyhow!("Nessuna Master Passphrase configurata")),
        };

        let iters = settings
            .privacy
            .pbkdf2_iterations
            .unwrap_or(vault::PBKDF2_ITERATIONS_LEGACY);
        let key =
            vault::verify_master_passphrase_with_iters(&current_passphrase, salt, verifier, iters)
                .map_err(|_| anyhow!("Master Passphrase attuale non valida"))?;

        // Put verified key in RAM briefly if we need to unlock existing master-protected items
        *self.master_key.write().await = Some(key);

        let master_items_count = self
            .db
            .list_vault_items()?
            .iter()
            .filter(|i| !i.uses_file_password)
            .count();

        let unlocked = if master_items_count > 0 {
            if !unlock_existing_vault {
                return Err(anyhow!(
                    "Ci sono {master_items_count} elementi nel Vault protetti con la Master: sbloccali prima di eliminarla"
                ));
            }
            self.unlock_all_vault_locked().await?
        } else {
            0
        };

        // Safety gate: NEVER delete Master salt/verifier if ANY Master-protected item still remains in DB!
        let remaining_master = self
            .db
            .list_vault_items()?
            .iter()
            .filter(|i| !i.uses_file_password)
            .count();
        if remaining_master > 0 {
            return Err(anyhow!(
                "Impossibile eliminare la Master Passphrase: {remaining_master} elementi Vault non sono stati sbloccati (controlla che tutti i dischi siano collegati)"
            ));
        }

        // Zero key in RAM and wipe master credentials from settings
        {
            let mut guard = self.master_key.write().await;
            if let Some(ref mut k) = *guard {
                k.fill(0);
            }
            *guard = None;
        }

        settings.privacy.mode = PrivacyMode::Off;
        settings.privacy.master_salt = None;
        settings.privacy.master_verifier = None;
        settings.privacy.pbkdf2_iterations = None;
        self.save_privacy_config(settings.privacy).await?;
        self.emit_vault_updated().await;
        Ok(unlocked)
    }

    pub async fn unlock_privacy_session(&self, passphrase: String) -> Result<()> {
        let privacy = self.settings.read().await.privacy.clone();
        let (salt, verifier) = match (&privacy.master_salt, &privacy.master_verifier) {
            (Some(s), Some(v)) => (s.as_str(), v.as_str()),
            _ => return Err(anyhow!("Nessuna Master Passphrase configurata")),
        };
        let iters = privacy
            .pbkdf2_iterations
            .unwrap_or(vault::PBKDF2_ITERATIONS_LEGACY);
        let key = vault::verify_master_passphrase_with_iters(&passphrase, salt, verifier, iters)
            .map_err(|_| anyhow!("Master Passphrase non valida"))?;
        {
            // The Master may have been changed while the key was being derived.
            let _settings_guard = self.settings_write_lock.lock().await;
            if self.settings.read().await.privacy.master_verifier != privacy.master_verifier {
                return Err(anyhow!(
                    "La Master Passphrase è appena stata cambiata: inserisci quella nuova"
                ));
            }
            *self.master_key.write().await = Some(key);
            self.touch_vault();
        }
        self.emit_vault_updated().await;
        Ok(())
    }

    /// The encrypted mount `path` (already resolved) belongs to, even if it is locked now.
    fn vault_containing(&self, path: &Path) -> Option<PathBuf> {
        let mut known = self.known_vault_mounts.lock().unwrap();
        if let Some(m) = mounts::mount_containing(path)
            && m.is_vault()
        {
            if known.insert(m.mount_point.clone()) {
                let _ = self.db.add_known_vault_mount(&m.mount_point);
            }
            return Some(m.mount_point);
        }
        known.iter().find(|m| path.starts_with(m)).cloned()
    }

    async fn wait_for_vault(&self, id: Uuid, mount: &Path) {
        let name = mount
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let mut entries = self.entries.lock().await;
        if let Some(e) = entries.get_mut(&id)
            && e.record.status != DownloadStatus::Paused
        {
            let msg = format!("In attesa: apri il vault «{name}» per continuare");
            e.metrics.speed_bps.store(0, Ordering::Relaxed);
            e.record.status = DownloadStatus::WaitingVault;
            e.record.error_message = Some(msg.clone());
            let _ = self.db.update_download_progress(
                id,
                e.metrics.downloaded.load(Ordering::Relaxed),
                DownloadStatus::WaitingVault,
                Some(&msg),
            );
        }
        self.mounts_recheck.store(true, Ordering::Relaxed);
    }

    /// Stops a running download because its vault is closing.
    async fn suspend_for_vault(&self, id: Uuid, mount: &Path) {
        if let Some(e) = self.entries.lock().await.get(&id) {
            e.metrics.cancel_flag.store(true, Ordering::SeqCst);
            let _ = e.metrics.cancel_tx.send(true);
        }
        self.wait_for_vault(id, mount).await;
    }

    /// Stops using an encrypted mount, so that it can be locked without forcing it.
    pub async fn release_vault(&self, mount: &Path) -> Result<()> {
        self.released_mounts
            .lock()
            .unwrap()
            .insert(mount.to_path_buf());
        let ids: Vec<Uuid> = self
            .entries
            .lock()
            .await
            .values()
            .filter(|e| {
                e.record.vault_mount.as_deref() == Some(mount)
                    && matches!(
                        e.record.status,
                        DownloadStatus::Queued
                            | DownloadStatus::Probing
                            | DownloadStatus::Downloading
                    )
            })
            .map(|e| e.record.id)
            .collect();
        for id in ids {
            self.suspend_for_vault(id, mount).await;
        }
        Ok(())
    }

    /// Reacts to vaults being locked or opened.
    async fn handle_mount_changes(&self) {
        let by_mount: HashMap<PathBuf, Vec<(Uuid, DownloadStatus)>> = {
            let entries = self.entries.lock().await;
            let mut map: HashMap<PathBuf, Vec<_>> = HashMap::new();
            for e in entries.values() {
                if let Some(m) = &e.record.vault_mount {
                    map.entry(m.clone())
                        .or_default()
                        .push((e.record.id, e.record.status));
                }
            }
            map
        };
        self.released_mounts
            .lock()
            .unwrap()
            .retain(|m| mounts::is_open(m));

        for (mount, downloads) in by_mount {
            let open = mounts::is_open(&mount);
            let released = self.released_mounts.lock().unwrap().contains(&mount);
            for (id, status) in downloads {
                match status {
                    DownloadStatus::Queued
                    | DownloadStatus::Probing
                    | DownloadStatus::Downloading
                        if !open =>
                    {
                        self.suspend_for_vault(id, &mount).await;
                    }
                    DownloadStatus::WaitingVault if open && !released => {
                        info!("Vault {} is open again", mount.display());
                        let _ = self.requeue(id).await;
                    }
                    _ => {}
                }
            }
        }

        for (part_path, mount) in self.db.list_vault_cleanup().unwrap_or_default() {
            if let Ok(root) = MountRoot::open(&mount) {
                remove_partial(&root.map(&part_path)).await;
                let _ = self.db.remove_vault_cleanup(&part_path);
            }
        }
    }

    fn touch_vault(&self) {
        self.vault_last_used
            .store(boot_time_secs(), Ordering::Relaxed);
        self.vault_lock_pending.store(false, Ordering::Relaxed);
    }

    pub async fn screen_locked(&self) {
        if self.settings.read().await.vault_lock_with_screen && self.is_privacy_unlocked().await {
            self.vault_lock_pending.store(true, Ordering::Relaxed);
        }
    }

    /// Locks the session when it has been unused for long enough or the screen was locked.
    /// Waits for running downloads (they need the key to enter the Vault) and Vault operations.
    async fn auto_lock_vault(&self) {
        if !self.is_privacy_unlocked().await {
            return;
        }
        let minutes = self.settings.read().await.vault_auto_lock_minutes;
        let unused_secs = boot_time_secs() - self.vault_last_used.load(Ordering::Relaxed);
        let expired = minutes > 0 && unused_secs >= i64::from(minutes) * 60;
        if !expired && !self.vault_lock_pending.load(Ordering::Relaxed) {
            return;
        }
        let downloads_running = self.entries.lock().await.values().any(|e| {
            matches!(
                e.record.status,
                DownloadStatus::Queued
                    | DownloadStatus::Probing
                    | DownloadStatus::Downloading
                    | DownloadStatus::Finalizing
            )
        });
        if downloads_running {
            return;
        }
        let Ok(_vault_guard) = self.vault_op_lock.try_lock() else {
            return;
        };
        self.vault_lock_pending.store(false, Ordering::Relaxed);
        self.lock_privacy_session().await;
        info!("Vault session locked automatically");
    }

    pub async fn lock_privacy_session(&self) {
        let mut guard = self.master_key.write().await;
        if let Some(ref mut k) = *guard {
            k.fill(0);
        }
        *guard = None;
        drop(guard);
        self.emit_vault_updated().await;
    }

    pub async fn list_vault(&self) -> Result<Vec<VaultSnapshot>> {
        let records = self.db.list_vault_items()?;
        let master = *self.master_key.read().await;
        let mut out = Vec::with_capacity(records.len());
        for r in records {
            let vault_filename = r
                .vault_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("vault_item")
                .to_string();
            let decrypted_name = if !r.uses_file_password {
                master.and_then(|k| {
                    vault::decrypt_metadata(&k, &r.nonce_hex, &r.meta_cipher_hex)
                        .ok()
                        .map(|m| m.original_filename)
                })
            } else {
                None
            };
            out.push(VaultSnapshot {
                id: r.id,
                vault_filename,
                dest_dir: r.dest_dir,
                size_bytes: r.size_bytes,
                content_encrypted: r.content_encrypted,
                uses_file_password: r.uses_file_password,
                created_at: r.created_at,
                decrypted_name,
            });
        }
        Ok(out)
    }

    async fn emit_vault_updated(&self) {
        if let Ok(items) = self.list_vault().await {
            let unlocked = self.is_privacy_unlocked().await;
            self.emit_event(DaemonEvent::VaultUpdated {
                items,
                privacy_unlocked: unlocked,
            });
        }
    }

    pub async fn unlock_vault_item(&self, id: Uuid, passphrase: Option<String>) -> Result<PathBuf> {
        let _vault_guard = self.vault_op_lock.lock().await;
        self.unlock_vault_item_locked(id, passphrase).await
    }

    async fn unlock_vault_item_locked(
        &self,
        id: Uuid,
        passphrase: Option<String>,
    ) -> Result<PathBuf> {
        let item = self
            .db
            .get_vault_item(id)?
            .ok_or_else(|| anyhow!("Elemento Vault non trovato"))?;

        if item.content_encrypted
            && complete_pending_vault_renames(&self.db)?.contains(&item.vault_path)
        {
            return Err(anyhow!(
                "File Vault non raggiungibile: {} (collega il disco e riprova)",
                item.vault_path.display()
            ));
        }

        let (key, meta) = if item.uses_file_password {
            let pw = passphrase
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("Inserisci la password dedicata di questo file"))?;
            let salt_hex = item
                .salt_hex
                .as_deref()
                .ok_or_else(|| anyhow!("Salt mancante per file cifrato"))?;
            let salt_vec = vault::hex_decode(salt_hex)?;
            if salt_vec.len() != 16 {
                return Err(anyhow!("Salt non valido"));
            }
            let mut salt = [0u8; 16];
            salt.copy_from_slice(&salt_vec);
            // Try OWASP 600k first, then fallback to legacy 200k for older per-file vault items
            let key_owasp =
                vault::derive_key_with_iters(&pw, &salt, vault::PBKDF2_ITERATIONS_OWASP);
            if let Ok(m) =
                vault::decrypt_metadata(&key_owasp, &item.nonce_hex, &item.meta_cipher_hex)
            {
                (key_owasp, m)
            } else {
                let key_legacy =
                    vault::derive_key_with_iters(&pw, &salt, vault::PBKDF2_ITERATIONS_LEGACY);
                let m =
                    vault::decrypt_metadata(&key_legacy, &item.nonce_hex, &item.meta_cipher_hex)
                        .map_err(|_| anyhow!("Password errata o metadati danneggiati"))?;
                (key_legacy, m)
            }
        } else {
            let k = if let Some(k) = *self.master_key.read().await {
                k
            } else if let Some(pw) = passphrase.filter(|s| !s.is_empty()) {
                self.unlock_privacy_session(pw).await?;
                self.master_key
                    .read()
                    .await
                    .ok_or_else(|| anyhow!("Sessione bloccata"))?
            } else {
                return Err(anyhow!(
                    "Sessione Privacy bloccata: inserisci la Master Passphrase"
                ));
            };
            let m = vault::decrypt_metadata(&k, &item.nonce_hex, &item.meta_cipher_hex)
                .map_err(|_| anyhow!("Password errata o metadati danneggiati"))?;
            (k, m)
        };

        // Never apply ConflictPolicy::Skip when unlocking from Vault (it would either overwrite
        // an existing file or delete the vault item silently); always fall back to Rename!
        let raw_policy = self.settings.read().await.conflict_policy;
        let unlock_policy = match raw_policy {
            ConflictPolicy::Skip => ConflictPolicy::Rename,
            other => other,
        };
        if !item.vault_path.exists() {
            return Err(anyhow!(
                "File Vault non raggiungibile: {} (collega il disco o apri il vault)",
                item.vault_path.display()
            ));
        }
        let final_path = if item.content_encrypted {
            tokio::fs::create_dir_all(&item.dest_dir).await?;
            let target = resolve_dest_path(&item.dest_dir, &meta.original_filename, unlock_policy);
            let src = item.vault_path.clone();
            let dst = target.clone();
            tokio::task::spawn_blocking(move || vault::decrypt_file_streaming(&src, &dst, &key))
                .await
                .map_err(|e| anyhow!("Decryption task failed: {e}"))??;
            let _ = tokio::fs::remove_file(&item.vault_path).await;
            target
        } else {
            finalize_part_file(
                &item.vault_path,
                &item.dest_dir,
                &meta.original_filename,
                unlock_policy,
            )
            .await?
        };

        self.touch_vault();
        // Zero-history: remove unlocked item from vault_items immediately
        self.db.delete_vault_item(id)?;
        self.emit_vault_updated().await;
        info!("Unlocked vault item -> {}", final_path.display());
        Ok(final_path)
    }

    pub async fn unlock_all_vault(&self) -> Result<usize> {
        let _vault_guard = self.vault_op_lock.lock().await;
        self.unlock_all_vault_locked().await
    }

    async fn unlock_all_vault_locked(&self) -> Result<usize> {
        let items = self.db.list_vault_items()?;
        let mut count = 0usize;
        for item in items {
            if !item.uses_file_password
                && self.unlock_vault_item_locked(item.id, None).await.is_ok()
            {
                count += 1;
            }
        }
        Ok(count)
    }

    pub async fn delete_vault_item(&self, id: Uuid) -> Result<()> {
        let _vault_guard = self.vault_op_lock.lock().await;
        if let Some(item) = self.db.get_vault_item(id)? {
            let _ = tokio::fs::remove_file(&item.vault_path).await;
            if item.content_encrypted {
                let reenc_path = item.vault_path.with_extension("cachyvault.reenc");
                let _ = tokio::fs::remove_file(&reenc_path).await;
                self.db.remove_pending_vault_rename(&reenc_path)?;
            }
        }
        self.db.delete_vault_item(id)?;
        self.emit_vault_updated().await;
        Ok(())
    }

    async fn requires_file_password(&self, id: Uuid) -> bool {
        self.entries
            .lock()
            .await
            .get(&id)
            .is_some_and(|e| e.record.requires_file_password)
    }

    /// Re-supplies the dedicated Vault password of a download (it is never written to disk) and
    /// resumes it.
    pub async fn set_file_password(self: &Arc<Self>, id: Uuid, password: String) -> Result<()> {
        if password.is_empty() {
            return Err(anyhow!("Inserisci la password dedicata di questo file"));
        }
        if !self.requires_file_password(id).await {
            return Err(anyhow!("Questo download non usa una password dedicata"));
        }
        self.file_passwords.lock().await.insert(id, password);
        self.resume(id).await
    }

    async fn finalize_with_privacy(
        &self,
        src_path: &Path,
        record: &DownloadRecord,
        original_filename: &str,
        conflict_policy: ConflictPolicy,
        vault_root: Option<&MountRoot>,
    ) -> Result<(PathBuf, bool)> {
        let download_id = record.id;
        let _vault_guard = self.vault_op_lock.lock().await;
        // Without its disk the destination is just a folder of the disk below
        if vault_root.is_none()
            && let Some(mount) = &record.dest_mount
            && !mounts::is_open(mount)
        {
            return Err(anyhow!(
                "il disco di destinazione {} non è collegato",
                mount.display()
            ));
        }
        // `dest_dir` goes through the vault handle; `real` gives back the path to show and store
        let mapped_dest = vault_root.map_or_else(
            || record.dest_dir.clone(),
            |root| root.map(&record.dest_dir),
        );
        let dest_dir = mapped_dest.as_path();
        let real = |p: &Path| vault_root.map_or_else(|| p.to_path_buf(), |root| root.unmap(p));
        let privacy_mode = self.settings.read().await.privacy.mode;
        // Kept in RAM until the download is really over, so that a retry can still use it.
        let file_pw = self.file_passwords.lock().await.get(&download_id).cloned();
        if privacy_mode == PrivacyMode::VaultEncrypted
            && file_pw.is_none()
            && self.requires_file_password(download_id).await
        {
            return Err(anyhow!(FILE_PASSWORD_MISSING));
        }

        match privacy_mode {
            PrivacyMode::Off | PrivacyMode::Discreet => {
                let p = finalize_part_file(src_path, dest_dir, original_filename, conflict_policy)
                    .await?;
                Ok((real(&p), false))
            }
            PrivacyMode::VaultNames => {
                let key = self.master_key.read().await.ok_or_else(|| {
                    anyhow!("Sessione Privacy bloccata: sblocca per salvare nel Vault")
                })?;
                let vault_id = Uuid::new_v4();
                let short = &vault_id.to_string()[..8];
                let anon_name = format!("ca_{short}.dat");
                let vault_path =
                    finalize_part_file(src_path, dest_dir, &anon_name, ConflictPolicy::Rename)
                        .await?;
                let size_bytes = tokio::fs::metadata(&vault_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                let (nonce_hex, meta_cipher_hex) = vault::encrypt_metadata(
                    &key,
                    &vault::VaultMetadata {
                        original_filename: original_filename.to_string(),
                    },
                )?;
                let rec = VaultRecord {
                    id: vault_id,
                    vault_path: real(&vault_path),
                    dest_dir: record.dest_dir.clone(),
                    size_bytes,
                    content_encrypted: false,
                    uses_file_password: false,
                    salt_hex: None,
                    nonce_hex,
                    meta_cipher_hex,
                    created_at: Utc::now().timestamp_millis(),
                };
                self.db.insert_vault_item(&rec)?;
                self.touch_vault();
                self.emit_vault_updated().await;
                Ok((real(&vault_path), true))
            }
            PrivacyMode::VaultEncrypted => {
                let (key, uses_file_password, salt, salt_hex) = if let Some(pw) = file_pw {
                    let s: [u8; 16] = vault::random_bytes()?;
                    let k = vault::derive_key(&pw, &s);
                    (k, true, s, Some(vault::hex_encode(&s)))
                } else {
                    let k = self.master_key.read().await.ok_or_else(|| {
                        anyhow!("Sessione Privacy bloccata: sblocca per cifrare nel Vault")
                    })?;
                    (k, false, [0u8; 16], None)
                };

                tokio::fs::create_dir_all(dest_dir).await?;
                let vault_id = Uuid::new_v4();
                let short = &vault_id.to_string()[..8];
                let anon_name = format!("ca_{short}.cachyvault");
                let vault_path = resolve_dest_path(dest_dir, &anon_name, ConflictPolicy::Rename);

                let src = src_path.to_path_buf();
                let dst = vault_path.clone();
                let encrypted = tokio::task::spawn_blocking(move || {
                    vault::encrypt_file_streaming(&src, &dst, &key, uses_file_password, &salt)
                })
                .await
                .map_err(|e| anyhow!("Encryption task failed: {e}"))
                .and_then(|r| r);
                let plain_bytes = match encrypted {
                    Ok(n) => n,
                    Err(e) => {
                        let _ = tokio::fs::remove_file(&vault_path).await;
                        return Err(e);
                    }
                };

                let (nonce_hex, meta_cipher_hex) = vault::encrypt_metadata(
                    &key,
                    &vault::VaultMetadata {
                        original_filename: original_filename.to_string(),
                    },
                )?;
                let rec = VaultRecord {
                    id: vault_id,
                    vault_path: real(&vault_path),
                    dest_dir: record.dest_dir.clone(),
                    size_bytes: plain_bytes,
                    content_encrypted: true,
                    uses_file_password,
                    salt_hex,
                    nonce_hex,
                    meta_cipher_hex,
                    created_at: Utc::now().timestamp_millis(),
                };
                if let Err(e) = self.db.insert_vault_item(&rec) {
                    let _ = tokio::fs::remove_file(&vault_path).await;
                    return Err(e);
                }
                // The plaintext goes away only once the Vault item is safely recorded.
                let _ = tokio::fs::remove_file(src_path).await;
                self.touch_vault();
                self.emit_vault_updated().await;
                Ok((real(&vault_path), true))
            }
        }
    }

    async fn http_client(&self) -> Client {
        self.client.read().await.clone()
    }

    pub async fn snapshots(&self) -> Vec<DownloadSnapshot> {
        let vault_encrypted =
            self.settings.read().await.privacy.mode == PrivacyMode::VaultEncrypted;
        let with_password: HashSet<Uuid> =
            self.file_passwords.lock().await.keys().copied().collect();
        let entries = self.entries.lock().await;
        let mut list: Vec<(&DownloadEntry, i32, i64)> = entries
            .values()
            .map(|e| (e, e.record.priority, e.record.created_at))
            .collect();
        list.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.cmp(&b.2)));

        list.into_iter()
            .map(|(e, _, _)| {
                let downloaded = e.metrics.downloaded.load(Ordering::Relaxed);
                let speed = e.metrics.speed_bps.load(Ordering::Relaxed);
                let total_override = e.metrics.total_override.load(Ordering::Relaxed);
                let total_size = e.record.total_size.or(if total_override > 0 {
                    Some(total_override)
                } else {
                    None
                });
                let eta_secs = match (total_size, speed) {
                    (Some(total), s) if s > 0 && total > downloaded => {
                        Some((total - downloaded) / s)
                    }
                    _ => None,
                };
                DownloadSnapshot {
                    id: e.record.id,
                    kind: e.record.kind,
                    url: e.record.url.clone(),
                    filename: e.record.filename.clone(),
                    dest_dir: e.record.dest_dir.clone(),
                    total_size,
                    downloaded_bytes: downloaded,
                    speed_bps: speed,
                    eta_secs,
                    active_chunks: e.metrics.active_chunks.load(Ordering::Relaxed),
                    supports_ranges: e.record.supports_ranges,
                    status: e.record.status,
                    error_message: e.record.error_message.clone(),
                    priority: e.record.priority,
                    file_password_missing: vault_encrypted
                        && e.record.requires_file_password
                        && !with_password.contains(&e.record.id),
                    vault_mount: e.record.vault_mount.clone(),
                }
            })
            .collect()
    }

    pub async fn test_debrid(&self, config: &DebridConfig) -> Result<String> {
        let client = self.http_client().await;
        debrid::test_connection(&client, config).await
    }

    pub async fn probe_url(&self, url: &str, headers: &DownloadHeaders) -> Result<ProbeResult> {
        validate_http_url(url)?;
        let client = self.http_client().await;

        // If a Debrid provider is configured and this is a supported filehoster, unlock it first!
        let mut effective_url = url.to_string();
        let mut debrid_hint_name: Option<String> = None;
        let mut debrid_hint_size: Option<u64> = None;
        let debrid_cfg = self.settings.read().await.debrid.clone();
        if debrid_cfg.provider != DebridProvider::None
            && !debrid_cfg.api_key.trim().is_empty()
            && debrid::is_filehoster_url(url)
        {
            match debrid::unrestrict_link(&client, &debrid_cfg, url).await {
                Ok(Some(unlocked)) => {
                    info!("Unlocked filehoster via Debrid: {} -> direct link", url);
                    effective_url = unlocked.download_url;
                    debrid_hint_name = unlocked.filename;
                    debrid_hint_size = unlocked.filesize;
                }
                Ok(None) => {}
                Err(e) => {
                    warn!("Debrid unrestrict failed for {}: {}", url, e);
                }
            }
        }

        let head_resp = self
            .apply_headers(client.head(&effective_url), headers)
            .send()
            .await;

        let need_get_fallback = match &head_resp {
            Ok(r) if r.status().is_success() => {
                let has_cd = r.headers().contains_key(CONTENT_DISPOSITION);
                let has_len = r.headers().contains_key(CONTENT_LENGTH);
                let looks_dynamic =
                    is_dynamic_script_url(r.url().as_str()) || r.url().query().is_some();
                // Many PHP/dynamic download endpoints omit Content-Disposition or Content-Length on HEAD
                !has_cd && (!has_len || looks_dynamic)
            }
            _ => true,
        };

        let (final_url, resp_headers, status) = if !need_get_fallback {
            let r = head_resp.unwrap();
            (r.url().to_string(), r.headers().clone(), r.status())
        } else {
            // GET with Range: bytes=0-0 retrieves real Content-Disposition, redirects, and total size
            // without downloading the body (only 1 byte if supported).
            match self
                .apply_headers(client.get(&effective_url), headers)
                .header(RANGE, "bytes=0-0")
                .send()
                .await
            {
                Ok(r) if r.status().is_success() || r.status() == StatusCode::PARTIAL_CONTENT => {
                    (r.url().to_string(), r.headers().clone(), r.status())
                }
                Ok(r) => {
                    if let Ok(hr) = head_resp {
                        if hr.status().is_success() {
                            (hr.url().to_string(), hr.headers().clone(), hr.status())
                        } else {
                            return Err(anyhow!("Server returned HTTP {}", r.status().as_u16()));
                        }
                    } else {
                        return Err(anyhow!("Server returned HTTP {}", r.status().as_u16()));
                    }
                }
                Err(e) => {
                    if let Ok(hr) = head_resp {
                        if hr.status().is_success() {
                            (hr.url().to_string(), hr.headers().clone(), hr.status())
                        } else {
                            return Err(anyhow!("Failed to probe URL: {e}"));
                        }
                    } else {
                        return Err(anyhow!("Failed to probe URL: {e}"));
                    }
                }
            }
        };

        let mut total_size = resp_headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());

        let mut supports_ranges = resp_headers
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_ascii_lowercase().contains("bytes"))
            .unwrap_or(false);

        if status == StatusCode::PARTIAL_CONTENT {
            supports_ranges = true;
            if let Some(cr) = resp_headers
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                && let Some(total_str) = cr.rsplit('/').next()
                && let Ok(parsed) = total_str.parse::<u64>()
            {
                total_size = Some(parsed);
            }
        }

        let etag = resp_headers
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let last_modified = resp_headers
            .get(LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let content_type = resp_headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());

        let filename = debrid_hint_name
            .filter(|s| !s.trim().is_empty())
            .map(|s| sanitize_filename(&s))
            .unwrap_or_else(|| extract_filename(&resp_headers, &final_url));
        let total_size = total_size.or(debrid_hint_size);

        Ok(ProbeResult {
            url: url.to_string(),
            final_url,
            filename,
            total_size,
            supports_ranges,
            etag,
            last_modified,
            content_type,
        })
    }

    pub async fn add_download(self: &Arc<Self>, params: AddDownloadParams) -> Result<Uuid> {
        validate_http_url(&params.url)?;
        let settings = self.settings.read().await.clone();

        let id = Uuid::new_v4();
        let mut dest_dir = params
            .dest_dir
            .unwrap_or_else(|| settings.default_download_dir.clone());
        let resolved_dest = mounts::resolve(&dest_dir);
        // A file meant for an encrypted folder must not touch the plain disk, not even half-way
        let (partials_dir, vault_mount) = match self.vault_containing(&resolved_dest) {
            Some(mount) => {
                dest_dir = resolved_dest.clone();
                (mount.join(mounts::PARTIALS_DIR_NAME), Some(mount))
            }
            None => {
                let dir = mounts::resolve(&settings.partials_dir);
                let mount = self.vault_containing(&dir);
                if mount.is_none() {
                    std::fs::create_dir_all(&dir)?;
                }
                (dir, mount)
            }
        };
        let dest_mount = self
            .vault_containing(&resolved_dest)
            .or_else(|| mounts::mount_containing(&resolved_dest).map(|m| m.mount_point));
        let part_path = match params.kind {
            DownloadKind::Http => partials_dir.join(format!("{id}.part")),
            DownloadKind::Media => partials_dir.join(format!("{id}-media")),
        };

        let (url, filename, total_size, supports_ranges, etag, last_modified) =
            if let Some(p) = params.probe {
                let name = params
                    .filename
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(p.filename);
                (
                    p.final_url,
                    sanitize_filename(&name),
                    p.total_size,
                    p.supports_ranges,
                    p.etag,
                    p.last_modified,
                )
            } else {
                let fallback_name = params
                    .filename
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| filename_from_url(&params.url));
                (
                    params.url,
                    sanitize_filename(&fallback_name),
                    None,
                    false,
                    None,
                    None,
                )
            };

        let status = if params.start_immediately {
            DownloadStatus::Queued
        } else {
            DownloadStatus::Paused
        };

        let file_password = params.file_password.filter(|s| !s.is_empty());

        let record = DownloadRecord {
            id,
            kind: params.kind,
            media_options: params.media_options,
            url,
            filename,
            dest_dir,
            part_path,
            headers: params.headers,
            total_size,
            downloaded_bytes: 0,
            etag,
            last_modified,
            supports_ranges: supports_ranges || params.kind == DownloadKind::Media,
            status,
            error_message: None,
            created_at: Utc::now().timestamp_millis(),
            priority: 0,
            expected_checksum: params.expected_checksum.filter(|s| !s.trim().is_empty()),
            requires_file_password: file_password.is_some(),
            dest_mount,
            vault_mount,
        };

        self.db.upsert_download(&record)?;

        let (tx, _) = watch::channel(false);
        let metrics = Arc::new(LiveMetrics {
            downloaded: AtomicU64::new(0),
            total_override: AtomicU64::new(total_size.unwrap_or(0)),
            active_chunks: AtomicU32::new(0),
            speed_bps: AtomicU64::new(0),
            cancel_flag: AtomicBool::new(false),
            delete_on_cancel: AtomicBool::new(false),
            cancel_tx: tx,
            running: AtomicBool::new(false),
        });

        if let Some(pw) = file_password {
            self.file_passwords.lock().await.insert(id, pw);
        }

        self.entries
            .lock()
            .await
            .insert(id, DownloadEntry { record, metrics });

        self.schedule_next().await;
        Ok(id)
    }

    pub async fn pause(&self, id: Uuid) -> Result<()> {
        let mut entries = self.entries.lock().await;
        if let Some(entry) = entries.get_mut(&id) {
            entry.metrics.cancel_flag.store(true, Ordering::SeqCst);
            let _ = entry.metrics.cancel_tx.send(true);
            entry.record.status = DownloadStatus::Paused;
            entry.record.downloaded_bytes = entry.metrics.downloaded.load(Ordering::Relaxed);
            entry.metrics.speed_bps.store(0, Ordering::Relaxed);
            self.db.update_download_progress(
                id,
                entry.record.downloaded_bytes,
                DownloadStatus::Paused,
                None,
            )?;
        }
        Ok(())
    }

    pub async fn resume(self: &Arc<Self>, id: Uuid) -> Result<()> {
        self.requeue(id).await?;
        self.schedule_next().await;
        Ok(())
    }

    async fn requeue(&self, id: Uuid) -> Result<()> {
        {
            let mut entries = self.entries.lock().await;
            if let Some(entry) = entries.get_mut(&id)
                && matches!(
                    entry.record.status,
                    DownloadStatus::Paused
                        | DownloadStatus::Error
                        | DownloadStatus::LinkExpired
                        | DownloadStatus::WaitingVault
                )
            {
                if let Some(m) = &entry.record.vault_mount {
                    self.released_mounts.lock().unwrap().remove(m);
                }
                entry.record.status = DownloadStatus::Queued;
                entry.record.error_message = None;
                self.db.update_download_progress(
                    id,
                    entry.metrics.downloaded.load(Ordering::Relaxed),
                    DownloadStatus::Queued,
                    None,
                )?;
            }
        }
        Ok(())
    }

    pub async fn cancel(&self, id: Uuid) -> Result<()> {
        let removed = {
            let mut entries = self.entries.lock().await;
            if let Some(entry) = entries.remove(&id) {
                entry.metrics.delete_on_cancel.store(true, Ordering::SeqCst);
                entry.metrics.cancel_flag.store(true, Ordering::SeqCst);
                let _ = entry.metrics.cancel_tx.send(true);
                Some(entry.record)
            } else {
                None
            }
        };

        // Zero-history policy: remove immediately from SQLite and delete .part file/dir
        self.file_passwords.lock().await.remove(&id);
        self.db.delete_download(id)?;
        if let Some(record) = removed {
            match &record.vault_mount {
                Some(mount) => match MountRoot::open(mount) {
                    Ok(root) => remove_partial(&root.map(&record.part_path)).await,
                    Err(_) => self.db.add_vault_cleanup(&record.part_path, mount)?,
                },
                None => remove_partial(&record.part_path).await,
            }
        }
        Ok(())
    }

    pub async fn pause_all(&self) -> Result<()> {
        let ids: Vec<Uuid> = {
            let entries = self.entries.lock().await;
            entries
                .values()
                .filter(|e| {
                    matches!(
                        e.record.status,
                        DownloadStatus::Downloading
                            | DownloadStatus::Queued
                            | DownloadStatus::Probing
                    )
                })
                .map(|e| e.record.id)
                .collect()
        };
        for id in ids {
            self.pause(id).await?;
        }
        Ok(())
    }

    pub async fn resume_all(self: &Arc<Self>) -> Result<()> {
        let ids: Vec<Uuid> = {
            let entries = self.entries.lock().await;
            entries
                .values()
                .filter(|e| {
                    matches!(
                        e.record.status,
                        DownloadStatus::Paused
                            | DownloadStatus::Error
                            | DownloadStatus::WaitingVault
                    )
                })
                .map(|e| e.record.id)
                .collect()
        };
        for id in ids {
            self.resume(id).await?;
        }
        Ok(())
    }

    pub async fn retry_errors(self: &Arc<Self>) -> Result<()> {
        let ids: Vec<Uuid> = {
            let entries = self.entries.lock().await;
            entries
                .values()
                .filter(|e| e.record.status == DownloadStatus::Error)
                .map(|e| e.record.id)
                .collect()
        };
        for id in ids {
            self.resume(id).await?;
        }
        Ok(())
    }

    pub async fn update_link(
        self: &Arc<Self>,
        id: Uuid,
        new_url: String,
        headers: Option<DownloadHeaders>,
    ) -> Result<()> {
        validate_http_url(&new_url)?;
        {
            let mut entries = self.entries.lock().await;
            let entry = entries
                .get_mut(&id)
                .ok_or_else(|| anyhow!("Download not found"))?;
            entry.record.url = new_url;
            if let Some(h) = headers {
                entry.record.headers = h;
            }
            entry.record.error_message = None;
            entry.record.status = DownloadStatus::Queued;
            self.db.upsert_download(&entry.record)?;
        }
        self.schedule_next().await;
        Ok(())
    }

    pub async fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.lock_privacy_session().await;
        self.file_passwords.lock().await.clear();
        let _ = self.pause_all().await;
        // Brief grace window for active workers to flush their chunk progress to SQLite
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    async fn monitor_loop(self: Arc<Self>) {
        let mut last_bytes: HashMap<Uuid, u64> = HashMap::new();
        let mut last_tick = Instant::now();
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        let mut sleep_inhibitor: Option<tokio::process::Child> = None;
        let mut mount_watcher = MountWatcher::new();

        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = self.schedule_notify.notified() => {
                    if self.stopped.load(Ordering::SeqCst) {
                        return;
                    }
                    self.schedule_next().await;
                    continue;
                }
            }
            if self.stopped.load(Ordering::SeqCst) {
                if let Some(mut child) = sleep_inhibitor.take() {
                    let _ = child.kill().await;
                }
                return;
            }
            let now = Instant::now();
            let dt = now.duration_since(last_tick).as_secs_f64().max(0.05);
            last_tick = now;

            let mut total_speed = 0u64;
            {
                let entries = self.entries.lock().await;
                last_bytes.retain(|id, _| entries.contains_key(id));

                for (id, entry) in entries.iter() {
                    let cur = entry.metrics.downloaded.load(Ordering::Relaxed);
                    if entry.record.status == DownloadStatus::Downloading {
                        if entry.record.kind == DownloadKind::Media {
                            // yt-dlp reports speed directly into metrics.speed_bps
                            let spd = entry.metrics.speed_bps.load(Ordering::Relaxed);
                            total_speed = total_speed.saturating_add(spd);
                        } else {
                            let prev = last_bytes.insert(*id, cur).unwrap_or(cur);
                            let delta = cur.saturating_sub(prev);
                            let inst_speed = (delta as f64 / dt) as u64;
                            // Smooth EMA for readable speed readout
                            let old_speed = entry.metrics.speed_bps.load(Ordering::Relaxed);
                            let smooth = if old_speed == 0 {
                                inst_speed
                            } else {
                                (old_speed * 6 + inst_speed * 4) / 10
                            };
                            entry.metrics.speed_bps.store(smooth, Ordering::Relaxed);
                            total_speed = total_speed.saturating_add(smooth);
                        }
                    } else {
                        entry.metrics.speed_bps.store(0, Ordering::Relaxed);
                        last_bytes.insert(*id, cur);
                    }
                }
            }

            let snapshots = self.snapshots().await;
            let has_active = snapshots.iter().any(|s| {
                matches!(
                    s.status,
                    DownloadStatus::Downloading
                        | DownloadStatus::Probing
                        | DownloadStatus::Finalizing
                )
            });

            // Prevent KDE/systemd from suspending while downloads are actively running
            if has_active && sleep_inhibitor.is_none() {
                if let Ok(child) = tokio::process::Command::new("systemd-inhibit")
                    .args([
                        "--what=sleep:idle",
                        "--who=CachyAll",
                        "--why=Downloads in progress",
                        "sleep",
                        "infinity",
                    ])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()
                {
                    sleep_inhibitor = Some(child);
                }
            } else if !has_active && let Some(mut child) = sleep_inhibitor.take() {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }

            self.emit_event(DaemonEvent::Snapshot {
                downloads: snapshots,
                total_speed_bps: total_speed,
            });

            if mount_watcher.changed() | self.mounts_recheck.swap(false, Ordering::Relaxed) {
                self.handle_mount_changes().await;
            }
            self.auto_lock_vault().await;

            // Enforce hourly scheduler (speed boost window or pause outside window)
            let (schedule, base_limit) = {
                let s = self.settings.read().await;
                (s.schedule.clone(), s.speed_limit_bps)
            };
            if schedule.enabled {
                let in_win = is_within_schedule(&schedule);
                if schedule.pause_outside_window {
                    if !in_win {
                        let _ = self.pause_all().await;
                    }
                } else {
                    // Night/boost window: unlimited inside window, configured cap outside
                    let desired = if in_win { None } else { base_limit };
                    if self.limiter.get_limit() != desired {
                        self.limiter.set_limit(desired);
                    }
                }
            }

            self.schedule_next().await;
        }
    }

    async fn schedule_next(self: &Arc<Self>) {
        let (max_concurrent, schedule) = {
            let s = self.settings.read().await;
            (s.max_concurrent.max(1), s.schedule.clone())
        };
        if schedule.enabled && schedule.pause_outside_window && !is_within_schedule(&schedule) {
            return;
        }
        let to_start: Vec<(Uuid, Arc<LiveMetrics>)> = {
            let mut entries = self.entries.lock().await;
            let active_count = entries
                .values()
                .filter(|e| {
                    matches!(
                        e.record.status,
                        DownloadStatus::Probing
                            | DownloadStatus::Downloading
                            | DownloadStatus::Finalizing
                    )
                })
                .count();

            if active_count >= max_concurrent {
                return;
            }

            let slots = max_concurrent - active_count;
            let mut queued: Vec<(Uuid, i32, i64)> = entries
                .values()
                .filter(|e| {
                    e.record.status == DownloadStatus::Queued
                        && !e.metrics.running.load(Ordering::SeqCst)
                })
                .map(|e| (e.record.id, e.record.priority, e.record.created_at))
                .collect();
            queued.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.cmp(&b.2)));

            let mut started = Vec::new();
            for (id, _, _) in queued.into_iter().take(slots) {
                if let Some(entry) = entries.get_mut(&id) {
                    entry.record.status = DownloadStatus::Probing;
                    entry.metrics.cancel_flag.store(false, Ordering::SeqCst);
                    let _ = entry.metrics.cancel_tx.send(false);
                    entry.metrics.running.store(true, Ordering::SeqCst);
                    started.push((id, Arc::clone(&entry.metrics)));
                }
            }
            started
        };

        for (id, metrics) in to_start {
            let engine = Arc::clone(self);
            tokio::spawn(async move {
                engine.clone().run_download(id).await;
                metrics.running.store(false, Ordering::SeqCst);
                engine.schedule_notify.notify_one();
            });
        }
    }

    pub async fn grab_links(
        &self,
        urls: Vec<String>,
        headers: DownloadHeaders,
    ) -> Vec<GrabbedLink> {
        let (proxy_url, cookies_browser) = {
            let s = self.settings.read().await;
            (s.proxy_url.clone(), s.ytdlp_cookies_browser.clone())
        };
        let mut results = Vec::new();
        for raw in urls {
            let trimmed = raw.trim().to_string();
            if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
                continue;
            }
            if ytdlp::is_media_url(&trimmed) {
                match ytdlp::probe_media(
                    &trimmed,
                    &headers,
                    proxy_url.as_deref(),
                    cookies_browser.as_deref(),
                )
                .await
                {
                    Ok(media) => {
                        if media.is_playlist && !media.entries.is_empty() {
                            let pl_name = sanitize_filename(&media.title);
                            for entry in media.entries {
                                results.push(GrabbedLink {
                                    id: Uuid::new_v4(),
                                    url: entry.url,
                                    filename: sanitize_filename(&entry.title),
                                    is_media: true,
                                    total_size: None,
                                    duration_secs: entry.duration_secs,
                                    available_heights: media.available_heights.clone(),
                                    headers: headers.clone(),
                                    probe: None,
                                    selected: true,
                                    playlist_title: Some(pl_name.clone()),
                                });
                            }
                        } else {
                            results.push(GrabbedLink {
                                id: Uuid::new_v4(),
                                url: media.url,
                                filename: sanitize_filename(&media.title),
                                is_media: true,
                                total_size: None,
                                duration_secs: media.duration_secs,
                                available_heights: media.available_heights,
                                headers: headers.clone(),
                                probe: None,
                                selected: true,
                                playlist_title: None,
                            });
                        }
                        continue;
                    }
                    Err(e) => {
                        warn!("Media probe failed in grab_links for {}: {}", trimmed, e);
                        results.push(GrabbedLink {
                            id: Uuid::new_v4(),
                            url: trimmed.clone(),
                            filename: sanitize_filename(&filename_from_url(&trimmed)),
                            is_media: true,
                            total_size: None,
                            duration_secs: None,
                            available_heights: Vec::new(),
                            headers: headers.clone(),
                            probe: None,
                            selected: true,
                            playlist_title: None,
                        });
                        continue;
                    }
                }
            }

            match self.probe_url(&trimmed, &headers).await {
                Ok(p) => {
                    results.push(GrabbedLink {
                        id: Uuid::new_v4(),
                        url: p.final_url.clone(),
                        filename: p.filename.clone(),
                        is_media: false,
                        total_size: p.total_size,
                        duration_secs: None,
                        available_heights: Vec::new(),
                        headers: headers.clone(),
                        probe: Some(p),
                        selected: true,
                        playlist_title: None,
                    });
                }
                Err(_) => {
                    results.push(GrabbedLink {
                        id: Uuid::new_v4(),
                        url: trimmed.clone(),
                        filename: sanitize_filename(&filename_from_url(&trimmed)),
                        is_media: false,
                        total_size: None,
                        duration_secs: None,
                        available_heights: Vec::new(),
                        headers: headers.clone(),
                        probe: None,
                        selected: true,
                        playlist_title: None,
                    });
                }
            }
        }
        results
    }

    async fn run_download(self: Arc<Self>, id: Uuid) {
        let (mut record, metrics) = {
            let entries = self.entries.lock().await;
            match entries.get(&id) {
                Some(e) => (e.record.clone(), Arc::clone(&e.metrics)),
                None => return,
            }
        };

        // Ask for a lost dedicated password before downloading, not at the very end.
        if record.requires_file_password
            && self.settings.read().await.privacy.mode == PrivacyMode::VaultEncrypted
            && !self.file_passwords.lock().await.contains_key(&id)
        {
            self.mark_error(id, DownloadStatus::Error, FILE_PASSWORD_MISSING.into())
                .await;
            return;
        }

        // Held until the end: keeps the vault from being locked normally, and keeps every write
        // inside it if it is forced.
        let vault_root = match &record.vault_mount {
            Some(mount) => match MountRoot::open(mount) {
                Ok(root) => Some(root),
                Err(_) => {
                    let mount = mount.clone();
                    self.wait_for_vault(id, &mount).await;
                    return;
                }
            },
            None => None,
        };

        if record.kind == DownloadKind::Media {
            self.run_media_download(record, metrics, vault_root).await;
            return;
        }

        // Step 1: Probe if we don't yet know size/range support
        if record.total_size.is_none() {
            match self.probe_url(&record.url, &record.headers).await {
                Ok(probe) => {
                    record.url = probe.final_url;
                    if record.filename.is_empty() || record.filename == "download.bin" {
                        record.filename = sanitize_filename(&probe.filename);
                    }
                    record.total_size = probe.total_size;
                    record.supports_ranges = probe.supports_ranges;
                    record.etag = probe.etag;
                    record.last_modified = probe.last_modified;
                    let _ = self.db.upsert_download(&record);
                    let mut entries = self.entries.lock().await;
                    if let Some(e) = entries.get_mut(&id) {
                        let status = e.record.status;
                        e.record = record.clone();
                        e.record.status = status;
                    }
                }
                Err(err) => {
                    warn!("Probe failed for {}: {}", record.url, err);
                    // Continue anyway; single-stream GET may still work
                }
            }
        }

        if metrics.cancel_flag.load(Ordering::SeqCst) {
            self.persist_stopped(id).await;
            return;
        }

        // Mark as Downloading
        {
            let mut entries = self.entries.lock().await;
            if let Some(e) = entries.get_mut(&id) {
                e.record.status = DownloadStatus::Downloading;
            }
        }
        let _ = self.db.update_download_progress(
            id,
            metrics.downloaded.load(Ordering::Relaxed),
            DownloadStatus::Downloading,
            None,
        );

        // `work` reaches the partial file through the vault handle; `record` keeps the real paths
        let mut work = record.clone();
        if let Some(root) = &vault_root {
            work.part_path = root.map(&record.part_path);
        }

        let conns = self.settings.read().await.connections_per_download.max(1);
        let result = if record.vault_mount.is_none()
            && record.supports_ranges
            && record.total_size.is_some_and(|s| s >= MIN_MULTI_CONN_SIZE)
            && conns > 1
        {
            self.download_multi_chunk(&work, &metrics, conns).await
        } else {
            self.download_single_stream(&work, &metrics).await
        };

        metrics.active_chunks.store(0, Ordering::Relaxed);
        metrics.speed_bps.store(0, Ordering::Relaxed);

        if metrics.delete_on_cancel.load(Ordering::SeqCst) {
            remove_partial(&work.part_path).await;
            return;
        }

        if metrics.cancel_flag.load(Ordering::SeqCst) {
            self.persist_stopped(id).await;
            return;
        }

        match result {
            Ok(()) => {
                // Finalize: verify checksum (if provided) and move from partials folder to dest_dir
                {
                    let mut entries = self.entries.lock().await;
                    if let Some(e) = entries.get_mut(&id) {
                        e.record.status = DownloadStatus::Finalizing;
                    }
                }

                let checksum_verified = if let Some(expected) = &record.expected_checksum {
                    match verify_file_checksum(&work.part_path, expected).await {
                        Ok(()) => Some(true),
                        Err(e) => {
                            error!("Checksum mismatch for {}: {}", record.filename, e);
                            self.mark_error(id, DownloadStatus::Error, e.to_string())
                                .await;
                            return;
                        }
                    }
                } else {
                    None
                };

                let (conflict_policy, privacy_mode) = {
                    let s = self.settings.read().await;
                    (s.conflict_policy, s.privacy.mode)
                };
                match self
                    .finalize_with_privacy(
                        &work.part_path,
                        &record,
                        &record.filename,
                        conflict_policy,
                        vault_root.as_ref(),
                    )
                    .await
                {
                    Ok((final_path, _in_vault)) => {
                        remove_partial(&work.part_path).await;
                        let total = metrics.downloaded.load(Ordering::Relaxed);
                        // Zero-history policy: delete from SQLite and active map immediately!
                        let _ = self.db.delete_download(id);
                        self.entries.lock().await.remove(&id);
                        self.file_passwords.lock().await.remove(&id);

                        let notif_name = if privacy_mode == PrivacyMode::Off {
                            info!(
                                "Completed download {} -> {}",
                                record.filename,
                                final_path.display()
                            );
                            record.filename.clone()
                        } else {
                            info!("Completed protected download -> {}", final_path.display());
                            "File protetto".into()
                        };
                        self.emit_event(DaemonEvent::DownloadCompleted {
                            id,
                            filename: notif_name,
                            dest_path: final_path,
                            total_bytes: total,
                            checksum_verified,
                        });
                        self.check_post_queue_action().await;
                    }
                    Err(e) => {
                        error!("Failed to finalize {}: {}", record.filename, e);
                        self.mark_error(id, DownloadStatus::Error, format!("Move failed: {e}"))
                            .await;
                    }
                }
            }
            Err(DownloadFailure::LinkExpired(msg)) => {
                self.mark_error(id, DownloadStatus::LinkExpired, msg).await;
            }
            Err(DownloadFailure::Transient(msg)) | Err(DownloadFailure::Other(msg)) => {
                self.mark_error(id, DownloadStatus::Error, msg).await;
            }
        }
    }

    async fn run_media_download(
        self: Arc<Self>,
        record: DownloadRecord,
        metrics: Arc<LiveMetrics>,
        vault_root: Option<MountRoot>,
    ) {
        let id = record.id;
        let work_dir = match &vault_root {
            Some(root) => root.map(&record.part_path),
            None => record.part_path.clone(),
        };
        {
            let mut entries = self.entries.lock().await;
            if let Some(e) = entries.get_mut(&id) {
                e.record.status = DownloadStatus::Downloading;
            }
        }
        let _ = self.db.update_download_progress(
            id,
            metrics.downloaded.load(Ordering::Relaxed),
            DownloadStatus::Downloading,
            None,
        );

        let speed_limit = self.limiter.get_limit();
        let (proxy_url, cookies_browser, conflict_policy) = {
            let s = self.settings.read().await;
            (
                s.proxy_url.clone(),
                s.ytdlp_cookies_browser.clone(),
                s.conflict_policy,
            )
        };
        let options = record.media_options.clone().unwrap_or_default();
        let mut cancel_rx = metrics.cancel_tx.subscribe();
        if metrics.cancel_flag.load(Ordering::SeqCst) {
            self.persist_stopped(id).await;
            return;
        }
        metrics.active_chunks.store(1, Ordering::Relaxed);

        let res = ytdlp::download_media_to_partial_dir(
            &record.url,
            &record.filename,
            &work_dir,
            &record.headers,
            &options,
            speed_limit,
            proxy_url.as_deref(),
            cookies_browser.as_deref(),
            ytdlp::MediaDownloadProgress {
                downloaded: &metrics.downloaded,
                total: &metrics.total_override,
                speed_bps: &metrics.speed_bps,
                cancel_flag: &metrics.cancel_flag,
                cancel_rx: &mut cancel_rx,
            },
        )
        .await;

        metrics.active_chunks.store(0, Ordering::Relaxed);
        metrics.speed_bps.store(0, Ordering::Relaxed);

        if metrics.delete_on_cancel.load(Ordering::SeqCst) {
            remove_partial(&work_dir).await;
            return;
        }

        if metrics.cancel_flag.load(Ordering::SeqCst) {
            self.persist_stopped(id).await;
            return;
        }

        match res {
            Ok(Some(output)) => {
                {
                    let mut entries = self.entries.lock().await;
                    if let Some(e) = entries.get_mut(&id) {
                        e.record.status = DownloadStatus::Finalizing;
                    }
                }
                let final_name = output
                    .main_file
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&record.filename)
                    .to_string();
                let privacy_mode = self.settings.read().await.privacy.mode;
                match self
                    .finalize_with_privacy(
                        &output.main_file,
                        &record,
                        &final_name,
                        conflict_policy,
                        vault_root.as_ref(),
                    )
                    .await
                {
                    Ok((final_path, _in_vault)) => {
                        // Subtitles follow the video: beside it, or into the Vault with the same key
                        for sidecar in &output.sidecar_files {
                            let Some(sname) = sidecar.file_name().and_then(|n| n.to_str()) else {
                                continue;
                            };
                            if let Err(e) = self
                                .finalize_with_privacy(
                                    sidecar,
                                    &record,
                                    sname,
                                    conflict_policy,
                                    vault_root.as_ref(),
                                )
                                .await
                            {
                                // Keep the partial folder: it still holds the subtitles
                                self.mark_error(
                                    id,
                                    DownloadStatus::Error,
                                    format!("Video salvato, ma non i sottotitoli: {e}"),
                                )
                                .await;
                                return;
                            }
                        }
                        remove_partial(&work_dir).await;
                        let total = metrics.downloaded.load(Ordering::Relaxed);
                        let _ = self.db.delete_download(id);
                        self.entries.lock().await.remove(&id);
                        self.file_passwords.lock().await.remove(&id);

                        let notif_name = if privacy_mode == PrivacyMode::Off {
                            info!(
                                "Completed media download {} -> {}",
                                final_name,
                                final_path.display()
                            );
                            final_name
                        } else {
                            info!("Completed protected media -> {}", final_path.display());
                            "File protetto".into()
                        };
                        self.emit_event(DaemonEvent::DownloadCompleted {
                            id,
                            filename: notif_name,
                            dest_path: final_path,
                            total_bytes: total,
                            checksum_verified: None,
                        });
                        self.check_post_queue_action().await;
                    }
                    Err(e) => {
                        self.mark_error(id, DownloadStatus::Error, format!("Move failed: {e}"))
                            .await;
                    }
                }
            }
            Ok(None) => self.persist_stopped(id).await,
            Err(e) => {
                self.mark_error(id, DownloadStatus::Error, e.to_string())
                    .await;
            }
        }
    }

    async fn check_post_queue_action(&self) {
        let action = *self.post_queue_action.read().await;
        if action == PostQueueAction::None {
            return;
        }
        let has_remaining = {
            let entries = self.entries.lock().await;
            entries.values().any(|e| {
                matches!(
                    e.record.status,
                    DownloadStatus::Queued
                        | DownloadStatus::Probing
                        | DownloadStatus::Downloading
                        | DownloadStatus::Finalizing
                )
            })
        };
        if has_remaining {
            return;
        }

        // Reset action before triggering so it won't fire twice
        *self.post_queue_action.write().await = PostQueueAction::None;
        self.emit_event(DaemonEvent::PostQueueActionUpdated {
            action: PostQueueAction::None,
        });

        let subcmd = match action {
            PostQueueAction::Suspend => "suspend",
            PostQueueAction::Shutdown => "poweroff",
            PostQueueAction::None => return,
        };
        info!("All downloads finished; executing post-queue action: systemctl {subcmd}");
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let _ = tokio::process::Command::new("systemctl")
                .arg(subcmd)
                .status()
                .await;
        });
    }

    /// Saves the state of a download whose worker was told to stop (by the user or by its vault).
    async fn persist_stopped(&self, id: Uuid) {
        let entries = self.entries.lock().await;
        if let Some(e) = entries.get(&id) {
            let status = match e.record.status {
                DownloadStatus::WaitingVault => DownloadStatus::WaitingVault,
                DownloadStatus::Queued => DownloadStatus::Queued,
                _ => DownloadStatus::Paused,
            };
            let _ = self.db.update_download_progress(
                id,
                e.metrics.downloaded.load(Ordering::Relaxed),
                status,
                e.record.error_message.as_deref(),
            );
        }
    }

    async fn mark_error(&self, id: Uuid, status: DownloadStatus, msg: String) {
        // Any failure while the vault is gone (its program crashed, say) just means "wait for it"
        let vault_mount = self
            .entries
            .lock()
            .await
            .get(&id)
            .and_then(|e| e.record.vault_mount.clone());
        if let Some(mount) = vault_mount
            && !mounts::is_open(&mount)
        {
            self.wait_for_vault(id, &mount).await;
            return;
        }
        let mut entries = self.entries.lock().await;
        if let Some(e) = entries.get_mut(&id) {
            e.record.status = status;
            e.record.error_message = Some(msg.clone());
            let dl = e.metrics.downloaded.load(Ordering::Relaxed);
            let _ = self.db.update_download_progress(id, dl, status, Some(&msg));
        }
    }

    async fn download_multi_chunk(
        &self,
        record: &DownloadRecord,
        metrics: &Arc<LiveMetrics>,
        num_conns: usize,
    ) -> std::result::Result<(), DownloadFailure> {
        let total_size = record.total_size.unwrap();
        if let Some(parent) = record.part_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| DownloadFailure::Other(format!("Cannot create partials dir: {e}")))?;
        }

        // Open and pre-allocate .part file (keep existing bytes for resume!)
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&record.part_path)
            .map_err(|e| DownloadFailure::Other(format!("Cannot open part file: {e}")))?;
        file.set_len(total_size)
            .map_err(|e| DownloadFailure::Other(format!("Cannot pre-allocate part file: {e}")))?;
        let shared_file = Arc::new(file);

        // Load existing chunks for resume, or create fresh chunks
        let mut chunks = self
            .db
            .load_chunks(record.id)
            .map_err(|e| DownloadFailure::Other(e.to_string()))?;

        if chunks.is_empty() {
            let chunk_size = total_size / num_conns as u64;
            for i in 0..num_conns {
                let start = i as u64 * chunk_size;
                let end = if i == num_conns - 1 {
                    total_size - 1
                } else {
                    (i as u64 + 1) * chunk_size - 1
                };
                chunks.push(ChunkState {
                    chunk_index: i as u32,
                    start_byte: start,
                    current_byte: start,
                    end_byte: end,
                    done: false,
                });
            }
            self.db
                .save_chunks(record.id, &chunks)
                .map_err(|e| DownloadFailure::Other(e.to_string()))?;
        }

        // Sync initial downloaded byte counter from persisted chunks
        let already_downloaded: u64 = chunks.iter().map(|c| c.downloaded()).sum();
        metrics
            .downloaded
            .store(already_downloaded, Ordering::Relaxed);

        // Build shared work-stealing chunk pool
        let active_chunks: Vec<Arc<ActiveChunk>> = chunks
            .into_iter()
            .map(|c| {
                Arc::new(ActiveChunk {
                    chunk_index: c.chunk_index,
                    start_byte: c.start_byte,
                    current_byte: AtomicU64::new(c.current_byte),
                    end_byte: AtomicU64::new(c.end_byte),
                    done: AtomicBool::new(c.done || c.current_byte > c.end_byte),
                })
            })
            .collect();

        let initial_work: Vec<Arc<ActiveChunk>> = active_chunks
            .iter()
            .filter(|c| !c.done.load(Ordering::Relaxed))
            .cloned()
            .collect();

        let pool = Arc::new(Mutex::new(active_chunks));
        let client = self.http_client().await;
        let mut handles = Vec::new();

        for first_chunk in initial_work {
            let client = client.clone();
            let db = Arc::clone(&self.db);
            let limiter = Arc::clone(&self.limiter);
            let file = Arc::clone(&shared_file);
            let metrics = Arc::clone(metrics);
            let rec = record.clone();
            let pool = Arc::clone(&pool);

            handles.push(tokio::spawn(async move {
                metrics.active_chunks.fetch_add(1, Ordering::Relaxed);
                let mut current_task = Some(first_chunk);
                let mut outcome = Ok(());

                while let Some(chunk) = current_task {
                    match download_chunk_with_retry(
                        &client, &db, &limiter, &file, &metrics, &rec, &chunk,
                    )
                    .await
                    {
                        Ok(()) => {
                            if metrics.cancel_flag.load(Ordering::SeqCst) {
                                break;
                            }
                            // Work-stealing: halve the largest remaining active chunk!
                            current_task = try_steal_chunk(&pool, &db, rec.id).await;
                        }
                        Err(e) => {
                            outcome = Err(e);
                            break;
                        }
                    }
                }

                metrics.active_chunks.fetch_sub(1, Ordering::Relaxed);
                outcome
            }));
        }

        let mut first_err: Option<DownloadFailure> = None;
        for h in handles {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(DownloadFailure::Other(format!("Worker panicked: {e}")));
                    }
                }
            }
        }

        // Persist latest chunk state on pause/exit
        let all_chunks_complete = {
            let guard = pool.lock().await;
            let snapshot: Vec<ChunkState> = guard.iter().map(|c| c.to_state()).collect();
            let _ = self.db.save_chunks(record.id, &snapshot);
            let total_dl: u64 = snapshot.iter().map(|c| c.downloaded()).sum();
            snapshot
                .iter()
                .all(|c| c.done && c.current_byte > c.end_byte)
                && total_dl == total_size
        };

        if let Some(err) = first_err {
            return Err(err);
        }

        if !metrics.cancel_flag.load(Ordering::SeqCst) && !all_chunks_complete {
            return Err(DownloadFailure::Other(
                "Download incompleto: alcuni blocchi non hanno raggiunto la dimensione attesa"
                    .into(),
            ));
        }

        Ok(())
    }

    async fn download_single_stream(
        &self,
        record: &DownloadRecord,
        metrics: &Arc<LiveMetrics>,
    ) -> std::result::Result<(), DownloadFailure> {
        let mut attempt = 0usize;
        loop {
            match self.download_single_stream_once(record, metrics).await {
                Ok(()) => return Ok(()),
                Err(DownloadFailure::Transient(msg))
                    if attempt < MAX_RETRY_ATTEMPTS
                        && !metrics.cancel_flag.load(Ordering::SeqCst) =>
                {
                    let delay = RETRY_BACKOFF_SECS[attempt.min(RETRY_BACKOFF_SECS.len() - 1)];
                    attempt += 1;
                    warn!(
                        "Transient stream error for {} (retry {}/{} in {}s): {}",
                        record.filename, attempt, MAX_RETRY_ATTEMPTS, delay, msg
                    );
                    tokio::time::sleep(Duration::from_secs(delay)).await;
                    if metrics.cancel_flag.load(Ordering::SeqCst) {
                        return Ok(());
                    }
                }
                Err(DownloadFailure::Transient(msg)) => return Err(DownloadFailure::Other(msg)),
                Err(e) => return Err(e),
            }
        }
    }

    async fn download_single_stream_once(
        &self,
        record: &DownloadRecord,
        metrics: &Arc<LiveMetrics>,
    ) -> std::result::Result<(), DownloadFailure> {
        if let Some(parent) = record.part_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| DownloadFailure::Other(format!("Cannot create partials dir: {e}")))?;
        }

        let mut existing_len = std::fs::metadata(&record.part_path)
            .map(|m| m.len())
            .unwrap_or(0);
        // Inside a vault only the bytes confirmed by a sync are trusted: a forced lock can lose or
        // damage what came after them.
        let in_vault = record.vault_mount.is_some();
        if in_vault {
            existing_len = existing_len.min(self.db.vault_synced_bytes(record.id).unwrap_or(0));
        }

        // Already complete (retry after a failed finalization): asking for more bytes would give 416
        if record.supports_ranges && existing_len > 0 && record.total_size == Some(existing_len) {
            metrics.downloaded.store(existing_len, Ordering::Relaxed);
            return Ok(());
        }

        let client = self.http_client().await;
        let mut req = self.apply_headers(client.get(&record.url), &record.headers);
        let mut offset = 0u64;

        if record.supports_ranges && existing_len > 0 {
            req = req.header(RANGE, format!("bytes={existing_len}-"));
            if let Some(etag) = &record.etag {
                req = req.header(IF_RANGE, etag.as_str());
            } else if let Some(lm) = &record.last_modified {
                req = req.header(IF_RANGE, lm.as_str());
            }
            offset = existing_len;
        }

        let resp = req
            .send()
            .await
            .map_err(|e| DownloadFailure::Transient(format!("Request failed: {e}")))?;

        let status = resp.status();
        if matches!(
            status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
        ) {
            return Err(DownloadFailure::LinkExpired(format!(
                "Server returned HTTP {} (link may have expired)",
                status.as_u16()
            )));
        }
        if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(DownloadFailure::Transient(format!(
                "Server returned HTTP {}",
                status.as_u16()
            )));
        }
        if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
            return Err(DownloadFailure::Other(format!(
                "Server returned HTTP {}",
                status.as_u16()
            )));
        }

        if status != StatusCode::PARTIAL_CONTENT {
            offset = 0;
        }
        if in_vault && offset == 0 {
            self.db
                .set_vault_synced_bytes(record.id, 0)
                .map_err(|e| DownloadFailure::Other(e.to_string()))?;
        }

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(offset == 0)
            .open(&record.part_path)
            .map_err(|e| DownloadFailure::Other(format!("Cannot open part file: {e}")))?;
        if in_vault {
            file.set_len(offset)
                .map_err(|e| DownloadFailure::Other(format!("Cannot trim part file: {e}")))?;
        }
        let checkpoint = |offset: u64| {
            if in_vault && file.sync_all().is_ok() {
                let _ = self.db.set_vault_synced_bytes(record.id, offset);
            }
        };
        let mut last_checkpoint = (Instant::now(), offset);

        metrics.downloaded.store(offset, Ordering::Relaxed);
        metrics.active_chunks.store(1, Ordering::Relaxed);

        let mut stream = resp.bytes_stream();
        let mut cancel_rx = metrics.cancel_tx.subscribe();
        if metrics.cancel_flag.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut last_db_flush = Instant::now();

        loop {
            let next_chunk = tokio::select! {
                _ = cancel_rx.changed() => {
                    if metrics.cancel_flag.load(Ordering::SeqCst) {
                        checkpoint(offset);
                        return Ok(());
                    }
                    continue;
                }
                item = stream.next() => item,
            };

            match next_chunk {
                Some(Ok(bytes)) => {
                    self.limiter.acquire(bytes.len()).await;
                    file.write_all_at(&bytes, offset)
                        .map_err(|e| DownloadFailure::Other(format!("Disk write error: {e}")))?;
                    offset += bytes.len() as u64;
                    metrics.downloaded.store(offset, Ordering::Relaxed);

                    if in_vault
                        && (last_checkpoint.0.elapsed() >= VAULT_CHECKPOINT_INTERVAL
                            || offset - last_checkpoint.1 >= VAULT_CHECKPOINT_BYTES)
                    {
                        checkpoint(offset);
                        last_checkpoint = (Instant::now(), offset);
                    }

                    if last_db_flush.elapsed() >= Duration::from_millis(500) {
                        let _ = self.db.update_download_progress(
                            record.id,
                            offset,
                            DownloadStatus::Downloading,
                            None,
                        );
                        last_db_flush = Instant::now();
                    }
                }
                Some(Err(e)) => {
                    checkpoint(offset);
                    let _ = self.db.update_download_progress(
                        record.id,
                        offset,
                        DownloadStatus::Downloading,
                        None,
                    );
                    return Err(DownloadFailure::Transient(format!("Stream error: {e}")));
                }
                None => break,
            }
        }

        checkpoint(offset);

        if !metrics.cancel_flag.load(Ordering::SeqCst)
            && let Some(expected_total) = record.total_size
            && offset != expected_total
        {
            let _ = self.db.update_download_progress(
                record.id,
                offset,
                DownloadStatus::Downloading,
                None,
            );
            return Err(DownloadFailure::Transient(format!(
                "Stream interrotto prematuramente ({offset} / {expected_total} byte)"
            )));
        }

        Ok(())
    }

    fn apply_headers(
        &self,
        mut req: reqwest::RequestBuilder,
        headers: &DownloadHeaders,
    ) -> reqwest::RequestBuilder {
        let ua = headers
            .user_agent
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(DEFAULT_USER_AGENT);
        req = req.header(USER_AGENT, ua);

        if let Some(cookie) = headers.cookie.as_deref().filter(|s| !s.trim().is_empty()) {
            req = req.header(COOKIE, cookie);
        }
        if let Some(referer) = headers.referer.as_deref().filter(|s| !s.trim().is_empty()) {
            req = req.header(REFERER, referer);
        }
        req
    }
}

enum DownloadFailure {
    LinkExpired(String),
    Transient(String),
    Other(String),
}

struct ActiveChunk {
    chunk_index: u32,
    start_byte: u64,
    current_byte: AtomicU64,
    end_byte: AtomicU64,
    done: AtomicBool,
}

impl ActiveChunk {
    fn to_state(&self) -> ChunkState {
        ChunkState {
            chunk_index: self.chunk_index,
            start_byte: self.start_byte,
            current_byte: self.current_byte.load(Ordering::Relaxed),
            end_byte: self.end_byte.load(Ordering::Relaxed),
            done: self.done.load(Ordering::Relaxed),
        }
    }
}

async fn try_steal_chunk(
    pool: &Arc<Mutex<Vec<Arc<ActiveChunk>>>>,
    db: &Arc<Database>,
    download_id: Uuid,
) -> Option<Arc<ActiveChunk>> {
    let mut guard = pool.lock().await;
    let mut best_idx: Option<usize> = None;
    let mut best_remaining: u64 = 0;

    for (idx, c) in guard.iter().enumerate() {
        if c.done.load(Ordering::Relaxed) {
            continue;
        }
        let cur = c.current_byte.load(Ordering::Relaxed);
        let end = c.end_byte.load(Ordering::Relaxed);
        if end > cur {
            let rem = end - cur;
            if rem >= MIN_STEAL_BYTES && rem > best_remaining {
                best_remaining = rem;
                best_idx = Some(idx);
            }
        }
    }

    let victim_idx = best_idx?;
    let victim = &guard[victim_idx];
    let cur = victim.current_byte.load(Ordering::Relaxed);
    let old_end = victim.end_byte.load(Ordering::Relaxed);
    if old_end <= cur || (old_end - cur) < MIN_STEAL_BYTES {
        return None;
    }

    let mid = cur + (old_end - cur) / 2;
    victim.end_byte.store(mid, Ordering::SeqCst);

    let next_index = guard.iter().map(|c| c.chunk_index).max().unwrap_or(0) + 1;
    let stolen = Arc::new(ActiveChunk {
        chunk_index: next_index,
        start_byte: mid + 1,
        current_byte: AtomicU64::new(mid + 1),
        end_byte: AtomicU64::new(old_end),
        done: AtomicBool::new(false),
    });
    guard.push(Arc::clone(&stolen));

    let snapshot: Vec<ChunkState> = guard.iter().map(|c| c.to_state()).collect();
    let _ = db.save_chunks(download_id, &snapshot);

    Some(stolen)
}

async fn download_chunk_with_retry(
    client: &Client,
    db: &Arc<Database>,
    limiter: &Arc<BandwidthLimiter>,
    file: &Arc<std::fs::File>,
    metrics: &Arc<LiveMetrics>,
    record: &DownloadRecord,
    chunk: &Arc<ActiveChunk>,
) -> std::result::Result<(), DownloadFailure> {
    let mut attempt = 0usize;
    loop {
        match download_single_chunk(client, db, limiter, file, metrics, record, chunk).await {
            Ok(()) => return Ok(()),
            Err(DownloadFailure::Transient(msg))
                if attempt < MAX_RETRY_ATTEMPTS && !metrics.cancel_flag.load(Ordering::SeqCst) =>
            {
                let delay = RETRY_BACKOFF_SECS[attempt.min(RETRY_BACKOFF_SECS.len() - 1)];
                attempt += 1;
                warn!(
                    "Chunk {} transient error (retry {}/{} in {}s): {}",
                    chunk.chunk_index, attempt, MAX_RETRY_ATTEMPTS, delay, msg
                );
                tokio::time::sleep(Duration::from_secs(delay)).await;
                if metrics.cancel_flag.load(Ordering::SeqCst) {
                    return Ok(());
                }
            }
            Err(DownloadFailure::Transient(msg)) => return Err(DownloadFailure::Other(msg)),
            Err(e) => return Err(e),
        }
    }
}

async fn download_single_chunk(
    client: &Client,
    db: &Arc<Database>,
    limiter: &Arc<BandwidthLimiter>,
    file: &Arc<std::fs::File>,
    metrics: &Arc<LiveMetrics>,
    record: &DownloadRecord,
    chunk: &Arc<ActiveChunk>,
) -> std::result::Result<(), DownloadFailure> {
    let cur_start = chunk.current_byte.load(Ordering::Relaxed);
    let cur_end = chunk.end_byte.load(Ordering::Relaxed);
    if cur_start > cur_end {
        chunk.done.store(true, Ordering::Relaxed);
        return Ok(());
    }

    let mut req = client.get(&record.url).header(
        USER_AGENT,
        record
            .headers
            .user_agent
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(DEFAULT_USER_AGENT),
    );
    if let Some(cookie) = record
        .headers
        .cookie
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        req = req.header(COOKIE, cookie);
    }
    if let Some(referer) = record
        .headers
        .referer
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        req = req.header(REFERER, referer);
    }

    req = req.header(RANGE, format!("bytes={cur_start}-{cur_end}"));
    if let Some(etag) = &record.etag {
        req = req.header(IF_RANGE, etag.as_str());
    } else if let Some(lm) = &record.last_modified {
        req = req.header(IF_RANGE, lm.as_str());
    }

    let resp = req.send().await.map_err(|e| {
        DownloadFailure::Transient(format!("Chunk {} request failed: {e}", chunk.chunk_index))
    })?;

    let status = resp.status();
    if matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
    ) {
        return Err(DownloadFailure::LinkExpired(format!(
            "HTTP {} (link expired or auth required)",
            status.as_u16()
        )));
    }
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        return Err(DownloadFailure::Transient(format!(
            "Chunk {} returned HTTP {}",
            chunk.chunk_index,
            status.as_u16()
        )));
    }
    if status != StatusCode::PARTIAL_CONTENT {
        if status == StatusCode::OK {
            return Err(DownloadFailure::Other(format!(
                "Chunk {} rifiutato: il server ha risposto HTTP 200 invece di 206 Partial Content (file modificato o Range non supportato)",
                chunk.chunk_index
            )));
        }
        return Err(DownloadFailure::Other(format!(
            "Chunk {} returned HTTP {}",
            chunk.chunk_index,
            status.as_u16()
        )));
    }
    if let Some(cr) = resp
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        let expected_prefix = format!("bytes {cur_start}-");
        if !cr.trim().starts_with(&expected_prefix) {
            return Err(DownloadFailure::Other(format!(
                "Chunk {} Content-Range inatteso: {}",
                chunk.chunk_index, cr
            )));
        }
    }

    let mut stream = resp.bytes_stream();
    let mut cancel_rx = metrics.cancel_tx.subscribe();
    if metrics.cancel_flag.load(Ordering::SeqCst) {
        return Ok(());
    }
    let mut last_flush = Instant::now();

    loop {
        let next = tokio::select! {
            _ = cancel_rx.changed() => {
                if metrics.cancel_flag.load(Ordering::SeqCst) {
                    let _ = db.update_chunk(record.id, &chunk.to_state());
                    return Ok(());
                }
                continue;
            }
            item = stream.next() => item,
        };

        match next {
            Some(Ok(bytes)) => {
                if bytes.is_empty() {
                    continue;
                }
                limiter.acquire(bytes.len()).await;

                // Re-read end_byte dynamically in case another worker stole our tail!
                let cur = chunk.current_byte.load(Ordering::Relaxed);
                let end = chunk.end_byte.load(Ordering::Relaxed);
                if cur > end {
                    break;
                }

                let max_writable = ((end - cur) + 1) as usize;
                let slice = &bytes[..bytes.len().min(max_writable)];

                file.write_all_at(slice, cur)
                    .map_err(|e| DownloadFailure::Other(format!("Disk write error: {e}")))?;

                let next_cur = cur + slice.len() as u64;
                chunk.current_byte.store(next_cur, Ordering::Relaxed);
                metrics
                    .downloaded
                    .fetch_add(slice.len() as u64, Ordering::Relaxed);

                if last_flush.elapsed() >= Duration::from_millis(500) {
                    let _ = db.update_chunk(record.id, &chunk.to_state());
                    last_flush = Instant::now();
                }

                if next_cur > chunk.end_byte.load(Ordering::Relaxed) {
                    break;
                }
            }
            Some(Err(e)) => {
                let _ = db.update_chunk(record.id, &chunk.to_state());
                return Err(DownloadFailure::Transient(format!(
                    "Chunk {} stream error: {e}",
                    chunk.chunk_index
                )));
            }
            None => break,
        }
    }

    let cur = chunk.current_byte.load(Ordering::Relaxed);
    let end = chunk.end_byte.load(Ordering::Relaxed);
    if cur > end {
        chunk.done.store(true, Ordering::Relaxed);
        let _ = db.update_chunk(record.id, &chunk.to_state());
        Ok(())
    } else if metrics.cancel_flag.load(Ordering::SeqCst) {
        let _ = db.update_chunk(record.id, &chunk.to_state());
        Ok(())
    } else {
        let _ = db.update_chunk(record.id, &chunk.to_state());
        Err(DownloadFailure::Transient(format!(
            "Chunk {} chiuso prematuramente (EOF a {cur}/{end})",
            chunk.chunk_index
        )))
    }
}

/// Verifies a downloaded file against an expected SHA256 or MD5 checksum.
/// Uses native `ring::digest::SHA256` for SHA256 (zero external process) and `md5sum` for MD5.
async fn verify_file_checksum(path: &Path, expected_raw: &str) -> Result<()> {
    let trimmed = expected_raw.trim().to_ascii_lowercase();
    let (is_sha256, expected_hex) = if let Some(rest) = trimmed.strip_prefix("sha256:") {
        (true, rest.trim().to_string())
    } else if let Some(rest) = trimmed.strip_prefix("md5:") {
        (false, rest.trim().to_string())
    } else if trimmed.len() == 64 {
        (true, trimmed)
    } else if trimmed.len() == 32 {
        (false, trimmed)
    } else {
        return Err(anyhow!(
            "Formato checksum non valido (usa 64 caratteri hex per SHA256 o 32 per MD5)"
        ));
    };

    let actual_hex = if is_sha256 {
        let p = path.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<String> {
            use std::io::Read;
            let mut file = std::fs::File::open(&p)?;
            let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                ctx.update(&buf[..n]);
            }
            let digest = ctx.finish();
            Ok(vault::hex_encode(digest.as_ref()))
        })
        .await
        .map_err(|e| anyhow!("SHA256 task failed: {e}"))??
    } else {
        let output = tokio::process::Command::new("md5sum")
            .arg("--")
            .arg(path)
            .output()
            .await
            .context("Failed to run md5sum")?;
        if !output.status.success() {
            return Err(anyhow!("md5sum failed to compute checksum"));
        }
        String::from_utf8_lossy(&output.stdout)
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_lowercase()
    };

    if actual_hex != expected_hex {
        return Err(anyhow!(
            "Checksum non corrispondente! Atteso {}, calcolato {}",
            &expected_hex[..expected_hex.len().min(12)],
            &actual_hex[..actual_hex.len().min(12)]
        ));
    }

    Ok(())
}

fn is_within_schedule(cfg: &ScheduleConfig) -> bool {
    let hour = Local::now().hour() as u8;
    let start = cfg.start_hour % 24;
    let end = cfg.end_hour % 24;
    if start == end {
        return true;
    }
    if start < end {
        hour >= start && hour < end
    } else {
        // Overnight window, e.g. 23:00 -> 07:00
        hour >= start || hour < end
    }
}

/// Moves a completed `.part` file from the partials directory to the final destination directory.
/// Applies `ConflictPolicy` (`Rename`, `Overwrite`, `Skip`) and handles cross-device `EXDEV`.
/// Deletes an unfinished file (or yt-dlp folder), and the hidden vault folder once it is empty.
async fn remove_partial(part_path: &Path) {
    if part_path.is_dir() {
        let _ = tokio::fs::remove_dir_all(part_path).await;
    } else {
        let _ = tokio::fs::remove_file(part_path).await;
    }
    if let Some(dir) = part_path
        .parent()
        .filter(|d| d.ends_with(mounts::PARTIALS_DIR_NAME))
    {
        let _ = tokio::fs::remove_dir(dir).await;
    }
}

async fn finalize_part_file(
    part_path: &Path,
    dest_dir: &Path,
    filename: &str,
    policy: ConflictPolicy,
) -> Result<PathBuf> {
    tokio::fs::create_dir_all(dest_dir).await?;
    let clean = sanitize_filename(filename);
    let direct_path = dest_dir.join(&clean);

    let final_path = match policy {
        ConflictPolicy::Rename => unique_dest_path(dest_dir, &clean),
        ConflictPolicy::Overwrite => {
            if direct_path.exists() {
                let _ = tokio::fs::remove_file(&direct_path).await;
            }
            direct_path
        }
        ConflictPolicy::Skip => {
            if direct_path.exists() {
                let _ = tokio::fs::remove_file(part_path).await;
                return Ok(direct_path);
            }
            direct_path
        }
    };

    match tokio::fs::rename(part_path, &final_path).await {
        Ok(()) => Ok(final_path),
        Err(err) if err.raw_os_error() == Some(libc::EXDEV) => {
            tokio::fs::copy(part_path, &final_path).await?;
            tokio::fs::remove_file(part_path).await?;
            Ok(final_path)
        }
        Err(err) => Err(err.into()),
    }
}

fn unique_dest_path(dest_dir: &Path, filename: &str) -> PathBuf {
    let clean = sanitize_filename(filename);
    let candidate = dest_dir.join(&clean);
    if !candidate.exists() {
        return candidate;
    }

    let path = Path::new(&clean);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("download");
    let ext = path.extension().and_then(|s| s.to_str());

    for n in 1..10_000 {
        let name = match ext {
            Some(e) => format!("{stem} ({n}).{e}"),
            None => format!("{stem} ({n})"),
        };
        let p = dest_dir.join(name);
        if !p.exists() {
            return p;
        }
    }
    dest_dir.join(format!("{}-{}", Uuid::new_v4(), clean))
}

fn resolve_dest_path(dest_dir: &Path, filename: &str, policy: ConflictPolicy) -> PathBuf {
    let clean = sanitize_filename(filename);
    let direct_path = dest_dir.join(&clean);
    match policy {
        ConflictPolicy::Rename => unique_dest_path(dest_dir, &clean),
        ConflictPolicy::Overwrite | ConflictPolicy::Skip => direct_path,
    }
}

pub fn extract_filename(headers: &reqwest::header::HeaderMap, final_url: &str) -> String {
    if let Some(cd) = headers
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
    {
        // Try RFC 5987 filename*=UTF-8''...
        if let Some(idx) = cd.to_ascii_lowercase().find("filename*=") {
            let rest = &cd[idx + 10..];
            let part = rest
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .trim_matches('"');
            if let Some((_, encoded)) = part.split_once("''")
                && let Ok(decoded) = percent_decode(encoded)
                && !decoded.trim().is_empty()
            {
                return sanitize_filename(&decoded);
            }
        }
        // Try standard filename="..."
        if let Some(idx) = cd.to_ascii_lowercase().find("filename=") {
            let rest = &cd[idx + 9..];
            let name = rest
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .trim_matches('"');
            if !name.is_empty() {
                return sanitize_filename(name);
            }
        }
    }

    sanitize_filename(&filename_from_url(final_url))
}

pub fn is_dynamic_script_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [".php", ".asp", ".aspx", ".jsp", ".cgi", ".do", ".action"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

fn is_dynamic_script_url(raw_url: &str) -> bool {
    if let Ok(parsed) = Url::parse(raw_url)
        && let Some(seg) = parsed.path_segments().and_then(|mut s| s.next_back())
    {
        return is_dynamic_script_name(seg);
    }
    false
}

pub fn filename_from_url(raw_url: &str) -> String {
    if let Ok(parsed) = Url::parse(raw_url) {
        // First check if the path segment itself is a real filename (not a dynamic script)
        if let Some(seg) = parsed.path_segments().and_then(|mut s| s.next_back()) {
            let decoded = percent_decode(seg).unwrap_or_else(|_| seg.to_string());
            if !decoded.trim().is_empty() && decoded != "/" && !is_dynamic_script_name(&decoded) {
                return decoded;
            }
        }
        // If path is e.g. download.php, inspect query parameters like ?file=archive.tgz
        for (k, v) in parsed.query_pairs() {
            let key = k.to_ascii_lowercase();
            if matches!(
                key.as_str(),
                "file" | "filename" | "name" | "download" | "f" | "attachment"
            ) {
                let candidate = sanitize_filename(&v);
                if candidate.contains('.') && !is_dynamic_script_name(&candidate) {
                    return candidate;
                }
            }
        }
        if let Some(seg) = parsed.path_segments().and_then(|mut s| s.next_back()) {
            let decoded = percent_decode(seg).unwrap_or_else(|_| seg.to_string());
            if !decoded.trim().is_empty() && decoded != "/" {
                return decoded;
            }
        }
    }
    "download.bin".to_string()
}

pub fn sanitize_filename(name: &str) -> String {
    let base = Path::new(name)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("download.bin");
    let cleaned: String = base
        .chars()
        .map(|c| match c {
            '/' | '\\' | '\0' | '\n' | '\r' => '_',
            _ => c,
        })
        .collect();
    if cleaned.trim().is_empty() || cleaned == "." || cleaned == ".." {
        "download.bin".to_string()
    } else {
        cleaned
    }
}

fn percent_decode(input: &str) -> Result<String> {
    let mut out = Vec::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex_str, 16)
        {
            out.push(val);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn unlocked_engine() -> (PathBuf, Arc<DownloadEngine>) {
        let base = std::env::temp_dir().join(format!("cachyall-autolock-{}", Uuid::new_v4()));
        let paths = AppPaths {
            data_dir: base.clone(),
            default_partials_dir: base.join("partials"),
            db_path: base.join("state.db"),
            socket_path: base.join("t.sock"),
            default_download_dir: base.join("dl"),
            default_video_dir: base.join("dl"),
            default_audio_dir: base.join("dl"),
            default_document_dir: base.join("dl"),
        };
        let engine = DownloadEngine::new(&paths).unwrap();
        engine
            .set_privacy_mode(PrivacyMode::VaultEncrypted, "master".into(), false)
            .await
            .unwrap();
        (base, engine)
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(700)).await;
    }

    #[tokio::test]
    async fn vault_locks_itself_when_unused() {
        let (base, engine) = unlocked_engine().await;
        let ten_minutes_ago = boot_time_secs() - 600;

        // Off by default
        engine
            .vault_last_used
            .store(ten_minutes_ago, Ordering::Relaxed);
        settle().await;
        assert!(engine.is_privacy_unlocked().await);

        let mut s = engine.get_settings().await;
        s.vault_auto_lock_minutes = 15;
        engine.update_settings(s.clone()).await.unwrap();
        settle().await;
        assert!(engine.is_privacy_unlocked().await, "not due yet");

        s.vault_auto_lock_minutes = 5;
        engine.update_settings(s).await.unwrap();
        settle().await;
        assert!(!engine.is_privacy_unlocked().await, "must be locked");

        // Unlocking restarts the countdown
        engine
            .unlock_privacy_session("master".into())
            .await
            .unwrap();
        settle().await;
        assert!(engine.is_privacy_unlocked().await);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn screen_lock_waits_for_running_downloads() {
        let (base, engine) = unlocked_engine().await;
        engine.screen_locked().await;
        settle().await;
        assert!(engine.is_privacy_unlocked().await, "disabled by default");

        let mut s = engine.get_settings().await;
        s.vault_lock_with_screen = true;
        engine.update_settings(s).await.unwrap();

        // A server that accepts connections and never answers keeps the download running
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let id = engine
            .add_download(AddDownloadParams {
                url: format!("http://{}/x.bin", listener.local_addr().unwrap()),
                filename: Some("x.bin".into()),
                dest_dir: None,
                headers: DownloadHeaders::default(),
                start_immediately: true,
                probe: None,
                confirmation_id: None,
                kind: DownloadKind::Http,
                media_options: None,
                expected_checksum: None,
                file_password: None,
            })
            .await
            .unwrap();
        engine.screen_locked().await;
        settle().await;
        assert!(engine.is_privacy_unlocked().await, "download still running");

        engine.cancel(id).await.unwrap();
        settle().await;
        assert!(!engine.is_privacy_unlocked().await, "must be locked now");
        let _ = std::fs::remove_dir_all(&base);
    }
}
