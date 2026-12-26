use crate::config::{AppPaths, validate_http_url};
use crate::db::Database;
use crate::debrid;
use crate::folders::{self, FolderState};
use crate::gallery;
use crate::i18n::{set_language, t};
use crate::integrity;
use crate::metalink::{self, MetalinkFile, Sources};
use crate::models::{
    AddDownloadParams, ChunkState, ConflictPolicy, DaemonEvent, DebridConfig, DebridProvider,
    DownloadHeaders, DownloadKind, DownloadRecord, DownloadSnapshot, DownloadStatus, GrabbedLink,
    MediaMode, MediaOptions, PostQueueAction, PrivacyConfig, PrivacyMode, ProbeResult,
    ScheduleConfig, Settings, VaultRecord, VaultSnapshot,
};
use crate::mounts::{self, MountRoot, MountWatcher};
use crate::network;
use crate::pieces::{Piece, Pieces, Playhead};
use crate::throttle::BandwidthLimiter;
use crate::tr;
use crate::vault;
use crate::vault_config;
use crate::watch::{Session, WatchServer};
use crate::ytdlp;
use anyhow::{Context, Result, anyhow};
use chrono::{Local, Timelike, Utc};
use futures_util::{FutureExt, StreamExt};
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
/// Smaller files are not worth looking for other servers.
const MIN_MIRRORED_SIZE: u64 = 20 * 1024 * 1024;
const MAX_RETRY_ATTEMPTS: usize = 3;
const RETRY_BACKOFF_SECS: [u64; 3] = [1, 3, 6];

pub(crate) struct LiveMetrics {
    pub(crate) downloaded: AtomicU64,
    total_override: AtomicU64,
    active_chunks: AtomicU32,
    speed_bps: AtomicU64,
    cancel_flag: AtomicBool,
    pub(crate) delete_on_cancel: AtomicBool,
    cancel_tx: watch::Sender<bool>,
    /// A worker is still running, possibly winding down after a pause: do not start another one.
    running: AtomicBool,
    /// All the bytes are in the partial file (which keeps its content even once moved).
    pub(crate) completed: AtomicBool,
    pub(crate) playhead: Playhead,
    /// The parts arrive in any order.
    multi_part: AtomicBool,
    /// Files of a gallery, and what it is waiting for.
    files: AtomicU32,
    note: std::sync::Mutex<Option<String>>,
    /// Parts of the running download, if it uses more than one connection.
    pub(crate) pieces: std::sync::Mutex<Option<Arc<Pieces>>>,
}

impl LiveMetrics {
    fn new(downloaded: u64, total: Option<u64>) -> Self {
        Self {
            downloaded: AtomicU64::new(downloaded),
            total_override: AtomicU64::new(total.unwrap_or(0)),
            active_chunks: AtomicU32::new(0),
            speed_bps: AtomicU64::new(0),
            cancel_flag: AtomicBool::new(false),
            delete_on_cancel: AtomicBool::new(false),
            cancel_tx: watch::channel(false).0,
            running: AtomicBool::new(false),
            completed: AtomicBool::new(false),
            playhead: Playhead::default(),
            multi_part: AtomicBool::new(false),
            files: AtomicU32::new(0),
            note: std::sync::Mutex::new(None),
            pieces: std::sync::Mutex::new(None),
        }
    }

    /// Completes when the worker has to stop.
    async fn cancelled(&self) {
        let mut rx = self.cancel_tx.subscribe();
        while !self.cancel_flag.load(Ordering::SeqCst) {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

struct DownloadEntry {
    record: DownloadRecord,
    metrics: Arc<LiveMetrics>,
}

/// LinkGrabber: links analysed at once, how many of them with yt-dlp, and for how long.
const GRAB_PARALLEL: usize = 8;
/// A server that sends nothing for this long is left, if there are others.
const STALLED_MIRROR: Duration = Duration::from_secs(20);
const METALINK_TIMEOUT: Duration = Duration::from_secs(8);
const GRAB_MEDIA_PARALLEL: usize = 3;
const GRAB_HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const GRAB_MEDIA_TIMEOUT: Duration = Duration::from_secs(90);

pub struct DownloadEngine {
    pub(crate) db: Arc<Database>,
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
    /// Remote folders used as a destination, to recognize them when they are not mounted.
    known_remote_mounts: std::sync::Mutex<HashSet<PathBuf>>,
    /// Mounts released on request: not touched again until they have been locked and reopened.
    released_mounts: std::sync::Mutex<HashSet<PathBuf>>,
    mounts_recheck: AtomicBool,
    network: std::sync::Mutex<NetworkState>,
    metered: AtomicBool,
    /// Complete files that do not match their checksum.
    checksum_failed: Mutex<HashSet<Uuid>>,
    /// Complete files the user accepted anyway.
    checksum_waived: Mutex<HashSet<Uuid>>,
    /// Finished, but the Vault was closed: saved as soon as it is opened.
    needs_master: Mutex<HashSet<Uuid>>,
    pub(crate) stopped: AtomicBool,
    /// Wakes the loop that checks the followed links.
    pub(crate) follow_notify: tokio::sync::Notify,
    pub(crate) follow_checking: AtomicBool,
    grab_media_slots: tokio::sync::Semaphore,
    /// Started the first time something is watched.
    watch_server: tokio::sync::OnceCell<Arc<WatchServer>>,
    /// Private folder of yt-dlp and ffmpeg.
    media_cache_dir: PathBuf,
    /// Only downloads added from this moment on (milliseconds since the epoch) can start.
    queue_from: AtomicI64,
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

fn file_password_missing() -> &'static str {
    t(
        "Dedicated password required: after a restart it must be entered again to protect this file",
        "Password dedicata richiesta: dopo un riavvio va inserita di nuovo per proteggere questo file",
    )
}

/// What the network rules allow right now.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NetworkState {
    Free,
    /// Every connection must be bound to this tunnel.
    Vpn(network::Tunnel),
    Blocked(String),
}

fn network_state(s: &Settings, metered: bool) -> NetworkState {
    if s.pause_on_metered && metered {
        return NetworkState::Blocked(
            t(
                "Waiting: the connection is metered (rule in Settings → Download & Network)",
                "In attesa: la connessione è a consumo (regola in Impostazioni → Download & Rete)",
            )
            .into(),
        );
    }
    if !s.vpn_only {
        return NetworkState::Free;
    }
    if s.proxy_url.as_deref().is_some_and(network::is_local_proxy) {
        return NetworkState::Blocked(
            t(
                "“Only with the VPN” cannot work with a proxy on this computer",
                "«Solo con la VPN» non può funzionare con un proxy su questo computer",
            )
            .into(),
        );
    }
    match network::active_vpn(s.vpn_interface.as_deref()) {
        Some(tunnel) => NetworkState::Vpn(tunnel),
        None => NetworkState::Blocked(
            t(
                "Waiting: the VPN is not active",
                "In attesa: la VPN non è attiva",
            )
            .into(),
        ),
    }
}

/// With `Vpn` the kernel itself refuses to send anything outside the tunnel, even if it goes down
/// in the middle of a transfer. With `Blocked` no connection can succeed at all.
fn build_client_for(proxy_url: Option<&str>, state: &NetworkState) -> Result<Client> {
    match state {
        NetworkState::Free => build_http_client(proxy_url, None),
        NetworkState::Vpn(t) => build_http_client(proxy_url, Some(&t.interface)),
        NetworkState::Blocked(_) => build_http_client(None, Some("cachyall-none")),
    }
}

fn build_http_client(proxy_url: Option<&str>, interface: Option<&str>) -> Result<Client> {
    let mut builder = Client::builder()
        .redirect(reqwest::redirect::Policy::limited(15))
        .connect_timeout(Duration::from_secs(20))
        .pool_max_idle_per_host(16);

    if let Some(interface) = interface {
        builder = builder.interface(interface);
    }

    if let Some(proxy_str) = proxy_url.filter(|s| !s.trim().is_empty()) {
        let proxy = reqwest::Proxy::all(proxy_str).with_context(|| {
            tr!(
                "Invalid proxy URL: {proxy_str}",
                "Indirizzo del proxy non valido: {proxy_str}"
            )
        })?;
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

fn vault_message(mount: &Path) -> String {
    let name = mount
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    tr!(
        "Waiting: open the vault “{name}” to continue",
        "In attesa: apri il vault «{name}» per continuare"
    )
}

fn disk_message(mount: &Path) -> String {
    tr!(
        "Waiting: connect {} to finish",
        "In attesa: collega {} per finire",
        mount.display()
    )
}

/// Shown while the download goes on, since its partial file is elsewhere.
fn disk_note(mount: &Path) -> String {
    tr!(
        "{} was disconnected: the download goes on, and the file is saved there when you connect it again",
        "{} è stato scollegato: il download continua, e il file viene salvato lì quando lo ricolleghi",
        mount.display()
    )
}

impl DownloadEngine {
    pub fn new(paths: &AppPaths) -> Result<Arc<Self>> {
        Self::open(paths, false)
    }

    /// With `only_new`, downloads left from before stay on hold until `release_queue`.
    pub fn open(paths: &AppPaths, only_new: bool) -> Result<Arc<Self>> {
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
        set_language(settings.language);
        let known_vault_mounts: HashSet<PathBuf> =
            db.list_known_vault_mounts()?.into_iter().collect();
        let known_remote_mounts: HashSet<PathBuf> =
            db.list_known_remote_mounts()?.into_iter().collect();
        // Never create folders where a locked vault would be mounted
        let partials = mounts::resolve(&settings.partials_dir);
        if !known_vault_mounts.iter().any(|m| partials.starts_with(m))
            && vault_config::declared_vault(&partials).is_none()
        {
            std::fs::create_dir_all(&settings.partials_dir)?;
        }

        let network = network_state(&settings, false);
        let client = build_client_for(settings.proxy_url.as_deref(), &network)
            .or_else(|_| build_client_for(None, &network))?;

        let limiter = Arc::new(BandwidthLimiter::new(settings.speed_limit_bps));
        let (events_tx, _) = broadcast::channel(256);

        let existing = db.list_downloads()?;
        let mut map = HashMap::new();
        for rec in existing {
            let metrics = Arc::new(LiveMetrics::new(rec.downloaded_bytes, rec.total_size));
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
            known_remote_mounts: std::sync::Mutex::new(known_remote_mounts),
            released_mounts: std::sync::Mutex::new(HashSet::new()),
            mounts_recheck: AtomicBool::new(true),
            network: std::sync::Mutex::new(network),
            metered: AtomicBool::new(false),
            checksum_failed: Mutex::new(HashSet::new()),
            checksum_waived: Mutex::new(HashSet::new()),
            needs_master: Mutex::new(HashSet::new()),
            stopped: AtomicBool::new(false),
            follow_notify: tokio::sync::Notify::new(),
            follow_checking: AtomicBool::new(false),
            grab_media_slots: tokio::sync::Semaphore::new(GRAB_MEDIA_PARALLEL),
            watch_server: tokio::sync::OnceCell::new(),
            media_cache_dir: paths.data_dir.join("media-cache"),
            queue_from: AtomicI64::new(if only_new {
                Utc::now().timestamp_millis()
            } else {
                0
            }),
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
        tokio::spawn(Arc::clone(&engine).follow_loop());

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
            let dir = mounts::resolve(dir);
            if self.vault_containing(&dir).is_none() {
                let _ = self.missing_disk(&dir);
            }
        }
        if self
            .vault_containing(&mounts::resolve(&new_settings.partials_dir))
            .is_none()
        {
            let dir = &new_settings.partials_dir;
            std::fs::create_dir_all(dir)
                .map_err(|e| anyhow!(folders::save_error(dir, &e.into())))?;
        }
        let network = network_state(&new_settings, self.metered.load(Ordering::Relaxed));
        let new_client = build_client_for(new_settings.proxy_url.as_deref(), &network)?;
        let _settings_guard = self.settings_write_lock.lock().await;
        // Privacy config can only be mutated via set_privacy_mode (requires Master Passphrase)
        new_settings.privacy = self.settings.read().await.privacy.clone();
        crate::privacy::clean_rules(&mut new_settings.privacy_rules);
        if new_settings.privacy.master_salt.is_none() {
            new_settings.privacy_rules.retain(|r| !r.mode.uses_vault());
        }
        self.db.save_settings(&new_settings)?;
        set_language(new_settings.language);
        self.limiter.set_limit(new_settings.speed_limit_bps);
        *self.client.write().await = new_client;
        *self.network.lock().unwrap() = network;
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
                    .map_err(|_| {
                        anyhow!(t(
                            "Invalid Master Passphrase",
                            "Master Passphrase non valida"
                        ))
                    })?;
            *self.master_key.write().await = Some(key);
        } else if mode != PrivacyMode::Off || !passphrase.is_empty() {
            // With no mode too: some sites, or single downloads, may have theirs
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

        self.save_waiting_for_master().await;
        self.emit_vault_updated().await;
        Ok(())
    }

    /// The Vault has been opened: goes on with what was waiting for it.
    async fn save_waiting_for_master(&self) {
        if !self.is_privacy_unlocked().await {
            return;
        }
        let waiting = std::mem::take(&mut *self.needs_master.lock().await);
        for id in waiting {
            let _ = self.requeue(id).await;
        }
    }

    /// The key of the Vault, to save a finished download in it.
    async fn master_key_for(&self, id: Uuid) -> Result<[u8; 32]> {
        if let Some(key) = *self.master_key.read().await {
            return Ok(key);
        }
        self.needs_master.lock().await.insert(id);
        Err(anyhow!(t(
            "the Vault is closed. Open it, and the file is saved by itself",
            "il Vault è chiuso. Aprilo, e il file viene salvato da solo"
        )))
    }

    /// Persists only the privacy section, on top of the latest settings.
    async fn save_privacy_config(&self, privacy: PrivacyConfig) -> Result<()> {
        let _settings_guard = self.settings_write_lock.lock().await;
        let mut settings = self.settings.read().await.clone();
        settings.privacy = privacy;
        if settings.privacy.master_salt.is_none() {
            settings.privacy_rules.retain(|r| !r.mode.uses_vault());
        }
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
            return Err(anyhow!(t(
                "The new Master Passphrase cannot be empty",
                "La nuova Master Passphrase non può essere vuota"
            )));
        }

        let settings = self.settings.read().await.clone();
        let (old_salt, old_verifier) = match (
            &settings.privacy.master_salt,
            &settings.privacy.master_verifier,
        ) {
            (Some(s), Some(v)) => (s.as_str(), v.as_str()),
            _ => {
                return Err(anyhow!(t(
                    "No Master Passphrase configured",
                    "Nessuna Master Passphrase configurata"
                )));
            }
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
        .map_err(|_| {
            anyhow!(t(
                "The current Master Passphrase is not valid",
                "Master Passphrase attuale non valida"
            ))
        })?;

        let (new_salt_hex, new_verifier_hex, new_key) =
            vault::init_master_passphrase(&new_passphrase)?;

        // Phase 1: Re-encrypt all Master-protected vault files to temporary files in RAM streaming
        // (zero plaintext on disk) without modifying original files or SQLite yet.
        // If ANY encrypted vault file is missing (e.g. disconnected drive), abort immediately!
        // Renames left pending by a previous rotation come first: their `.reenc` is the only
        // valid copy and Phase 1 would overwrite it.
        if let Some(path) = complete_pending_vault_renames(&self.db)?.iter().next() {
            return Err(anyhow!(tr!(
                "A previous Master change is still pending for {}: connect the disk and try again",
                "Un cambio Master precedente è ancora in sospeso per {}: collega il disco e riprova",
                path.display()
            )));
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
                return Err(anyhow!(tr!(
                    "Vault file not reachable: {} (connect the disk before changing the Master)",
                    "File Vault non raggiungibile: {} (collega il disco prima di cambiare Master)",
                    item.vault_path.display()
                )));
            }
            let meta = vault::decrypt_metadata(&old_key, &item.nonce_hex, &item.meta_cipher_hex)
                .with_context(|| {
                    tr!(
                        "Cannot decrypt the Vault metadata {}",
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
            _ => {
                return Err(anyhow!(t(
                    "No Master Passphrase configured",
                    "Nessuna Master Passphrase configurata"
                )));
            }
        };

        let iters = settings
            .privacy
            .pbkdf2_iterations
            .unwrap_or(vault::PBKDF2_ITERATIONS_LEGACY);
        let key =
            vault::verify_master_passphrase_with_iters(&current_passphrase, salt, verifier, iters)
                .map_err(|_| {
                    anyhow!(t(
                        "The current Master Passphrase is not valid",
                        "Master Passphrase attuale non valida"
                    ))
                })?;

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
                return Err(anyhow!(tr!(
                    "There are {master_items_count} Vault items protected with the Master: unlock them before deleting it",
                    "Ci sono {master_items_count} elementi nel Vault protetti con la Master: sbloccali prima di eliminarla"
                )));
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
            return Err(anyhow!(tr!(
                "Cannot delete the Master Passphrase: {remaining_master} Vault items were not unlocked (check that all the disks are connected)",
                "Impossibile eliminare la Master Passphrase: {remaining_master} elementi Vault non sono stati sbloccati (controlla che tutti i dischi siano collegati)"
            )));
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
        // Without a Master the downloads meant for the Vault cannot enter it
        for e in self.entries.lock().await.values_mut() {
            if e.record.privacy.is_some_and(PrivacyMode::uses_vault)
                && !e.record.requires_file_password
            {
                e.record.privacy = None;
                self.db.upsert_download(&e.record)?;
            }
        }
        self.emit_vault_updated().await;
        Ok(unlocked)
    }

    pub async fn unlock_privacy_session(&self, passphrase: String) -> Result<()> {
        let privacy = self.settings.read().await.privacy.clone();
        let (salt, verifier) = match (&privacy.master_salt, &privacy.master_verifier) {
            (Some(s), Some(v)) => (s.as_str(), v.as_str()),
            _ => {
                return Err(anyhow!(t(
                    "No Master Passphrase configured",
                    "Nessuna Master Passphrase configurata"
                )));
            }
        };
        let iters = privacy
            .pbkdf2_iterations
            .unwrap_or(vault::PBKDF2_ITERATIONS_LEGACY);
        let key = vault::verify_master_passphrase_with_iters(&passphrase, salt, verifier, iters)
            .map_err(|_| {
                anyhow!(t(
                    "Invalid Master Passphrase",
                    "Master Passphrase non valida"
                ))
            })?;
        {
            // The Master may have been changed while the key was being derived.
            let _settings_guard = self.settings_write_lock.lock().await;
            if self.settings.read().await.privacy.master_verifier != privacy.master_verifier {
                return Err(anyhow!(t(
                    "The Master Passphrase has just been changed: enter the new one",
                    "La Master Passphrase è appena stata cambiata: inserisci quella nuova"
                )));
            }
            *self.master_key.write().await = Some(key);
            self.touch_vault();
        }
        self.save_waiting_for_master().await;
        self.emit_vault_updated().await;
        Ok(())
    }

    /// Tells the engine whether the connection is metered.
    pub fn set_metered(&self, metered: bool) {
        self.metered.store(metered, Ordering::Relaxed);
    }

    pub(crate) fn network_block(&self) -> Option<String> {
        match &*self.network.lock().unwrap() {
            NetworkState::Blocked(reason) => Some(reason.clone()),
            _ => None,
        }
    }

    /// Address yt-dlp must use as source so that it stays inside the VPN.
    fn vpn_address(&self) -> Option<std::net::IpAddr> {
        match &*self.network.lock().unwrap() {
            NetworkState::Vpn(t) => Some(t.address),
            _ => None,
        }
    }

    /// Applies the network rules: called on every tick, it costs nothing when they are off.
    async fn enforce_network_rules(&self) {
        let settings = self.settings.read().await.clone();
        let state = network_state(&settings, self.metered.load(Ordering::Relaxed));
        let changed = *self.network.lock().unwrap() != state;
        if changed {
            info!("Network rules: {state:?}");
            match build_client_for(settings.proxy_url.as_deref(), &state) {
                Ok(client) => {
                    *self.client.write().await = client;
                    *self.network.lock().unwrap() = state.clone();
                }
                Err(e) => warn!("Cannot rebuild the HTTP client: {e}"),
            }
        }
        let by_status: Vec<(Uuid, DownloadStatus, DownloadKind)> = self
            .entries
            .lock()
            .await
            .values()
            .map(|e| (e.record.id, e.record.status, e.record.kind))
            .collect();
        for (id, status, kind) in by_status {
            let running = matches!(
                status,
                DownloadStatus::Queued | DownloadStatus::Probing | DownloadStatus::Downloading
            );
            match &state {
                NetworkState::Blocked(reason) if running => {
                    self.suspend(id, DownloadStatus::WaitingNetwork, reason)
                        .await;
                }
                // yt-dlp keeps the address it started with: start it again on the new one
                NetworkState::Vpn(_)
                    if changed
                        && kind == DownloadKind::Media
                        && running
                        && status != DownloadStatus::Queued =>
                {
                    self.suspend(
                        id,
                        DownloadStatus::WaitingNetwork,
                        t("The VPN has changed", "La VPN è cambiata"),
                    )
                    .await;
                }
                NetworkState::Free | NetworkState::Vpn(_)
                    if status == DownloadStatus::WaitingNetwork =>
                {
                    let _ = self.requeue(id).await;
                }
                _ => {}
            }
        }
    }

    async fn media_context(&self) -> ytdlp::MediaContext {
        let s = self.settings.read().await;
        ytdlp::MediaContext {
            proxy_url: s.proxy_url.clone(),
            cookies_browser: s.ytdlp_cookies_browser.clone(),
            source_address: self.vpn_address(),
            cache_dir: self.media_cache_dir.clone(),
        }
    }

    /// Lists a channel or playlist with yt-dlp, within the network rules.
    pub(crate) async fn list_media_feed(
        &self,
        url: &str,
        max_entries: Option<usize>,
    ) -> Result<ytdlp::Feed> {
        if let Some(reason) = self.network_block() {
            return Err(anyhow!(reason));
        }
        ytdlp::list_feed(url, &self.media_context().await, max_entries).await
    }

    pub(crate) async fn list_gallery_feed(
        &self,
        url: &str,
        options: &MediaOptions,
        max_entries: usize,
    ) -> Result<ytdlp::Feed> {
        if let Some(reason) = self.network_block() {
            return Err(anyhow!(reason));
        }
        gallery::list_feed(url, options, &self.media_context().await, max_entries).await
    }

    /// Analyses a media page with yt-dlp, within the network rules.
    pub async fn probe_media(
        &self,
        url: &str,
        headers: &DownloadHeaders,
    ) -> Result<crate::models::MediaProbeResult> {
        if let Some(reason) = self.network_block() {
            return Err(anyhow!(reason));
        }
        ytdlp::probe_media(url, headers, &self.media_context().await).await
    }

    /// Where downloads can be saved. A closed vault is fine: they wait for it.
    pub async fn check_folders(self: &Arc<Self>, dirs: Vec<PathBuf>) -> Vec<FolderState> {
        let engine = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            dirs.iter().map(|dir| engine.folder_state(dir)).collect()
        })
        .await
        .unwrap_or_default()
    }

    fn folder_state(&self, dir: &Path) -> FolderState {
        if dir.is_absolute() {
            let resolved = mounts::resolve(dir);
            match self.vault_containing(&resolved) {
                Some(mount) if !mounts::is_open(&mount) => return FolderState::VaultClosed,
                Some(_) => {}
                None => {
                    if let Some(mount) = self.missing_disk(&resolved) {
                        return FolderState::DiskMissing(mount);
                    }
                }
            }
        }
        folders::check(dir)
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
        known
            .iter()
            .find(|m| path.starts_with(m))
            .cloned()
            .or_else(|| vault_config::declared_vault(path))
    }

    /// The disk or the remote folder `path` (already resolved) belongs to, if it is not mounted.
    fn missing_disk(&self, path: &Path) -> Option<PathBuf> {
        let mut known = self.known_remote_mounts.lock().unwrap();
        if let Some(m) = mounts::mount_containing(path)
            && m.is_detachable()
        {
            if known.insert(m.mount_point.clone()) {
                let _ = self.db.add_known_remote_mount(&m.mount_point);
            }
            return None;
        }
        known
            .iter()
            .filter(|m| path.starts_with(m) && !mounts::is_mounted(m))
            // With something inside it has become a folder like any other
            .find(|m| std::fs::read_dir(m).map_or(true, |mut files| files.next().is_none()))
            .cloned()
            .or_else(|| folders::missing_disk(path))
    }

    async fn wait_for_vault(&self, id: Uuid, mount: &Path) {
        self.set_waiting(id, DownloadStatus::WaitingVault, &vault_message(mount))
            .await;
        self.mounts_recheck.store(true, Ordering::Relaxed);
    }

    async fn set_waiting(&self, id: Uuid, status: DownloadStatus, msg: &str) {
        let mut entries = self.entries.lock().await;
        if let Some(e) = entries.get_mut(&id)
            && e.record.status != DownloadStatus::Paused
        {
            e.metrics.speed_bps.store(0, Ordering::Relaxed);
            e.record.status = status;
            e.record.error_message = Some(msg.to_string());
            let _ = self.db.update_download_progress(
                id,
                e.metrics.downloaded.load(Ordering::Relaxed),
                status,
                Some(msg),
            );
        }
    }

    /// Stops a running download that has to wait for something outside of it.
    async fn suspend(&self, id: Uuid, status: DownloadStatus, msg: &str) {
        if let Some(e) = self.entries.lock().await.get(&id) {
            e.metrics.cancel_flag.store(true, Ordering::SeqCst);
            let _ = e.metrics.cancel_tx.send(true);
        }
        self.set_waiting(id, status, msg).await;
    }

    async fn suspend_for_vault(&self, id: Uuid, mount: &Path) {
        self.suspend(id, DownloadStatus::WaitingVault, &vault_message(mount))
            .await;
        self.mounts_recheck.store(true, Ordering::Relaxed);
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

    /// Reacts to the disks of the destinations being disconnected or connected again.
    async fn handle_disk_changes(&self) {
        let mut back = Vec::new();
        for e in self.entries.lock().await.values() {
            let Some(mount) = &e.record.dest_mount else {
                continue;
            };
            if e.record.vault_mount.is_some() {
                continue;
            }
            let is_mounted = mounts::is_mounted(mount);
            let note = disk_note(mount);
            let mut shown = e.metrics.note.lock().unwrap();
            if is_mounted && shown.as_ref() == Some(&note) {
                *shown = None;
            }
            match e.record.status {
                DownloadStatus::WaitingDisk if is_mounted => back.push(e.record.id),
                DownloadStatus::Downloading if !is_mounted => *shown = Some(note),
                _ => {}
            }
        }
        for id in back {
            let _ = self.requeue(id).await;
        }
    }

    /// Reacts to vaults being locked or opened.
    async fn handle_mount_changes(&self) {
        self.handle_disk_changes().await;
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
                is_missing: !r.vault_path.exists(),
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
            .ok_or_else(|| anyhow!(t("Vault item not found", "Elemento Vault non trovato")))?;

        if item.content_encrypted
            && complete_pending_vault_renames(&self.db)?.contains(&item.vault_path)
        {
            return Err(anyhow!(tr!(
                "Vault file not reachable: {} (connect the disk and try again)",
                "File Vault non raggiungibile: {} (collega il disco e riprova)",
                item.vault_path.display()
            )));
        }

        let (key, meta) = if item.uses_file_password {
            let pw = passphrase.filter(|s| !s.is_empty()).ok_or_else(|| {
                anyhow!(t(
                    "Enter the dedicated password of this file",
                    "Inserisci la password dedicata di questo file"
                ))
            })?;
            let salt_hex = item.salt_hex.as_deref().ok_or_else(|| {
                anyhow!(t(
                    "Missing salt for an encrypted file",
                    "Salt mancante per file cifrato"
                ))
            })?;
            let salt_vec = vault::hex_decode(salt_hex)?;
            if salt_vec.len() != 16 {
                return Err(anyhow!(t("Invalid salt", "Salt non valido")));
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
                        .map_err(|_| {
                            anyhow!(t(
                                "Wrong password or damaged metadata",
                                "Password errata o metadati danneggiati"
                            ))
                        })?;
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
                    .ok_or_else(|| anyhow!(t("The Vault is closed", "Il Vault è chiuso")))?
            } else {
                return Err(anyhow!(t(
                    "The Vault is closed: enter the Master Passphrase",
                    "Il Vault è chiuso: inserisci la Master Passphrase"
                )));
            };
            let m = vault::decrypt_metadata(&k, &item.nonce_hex, &item.meta_cipher_hex).map_err(
                |_| {
                    anyhow!(t(
                        "Wrong password or damaged metadata",
                        "Password errata o metadati danneggiati"
                    ))
                },
            )?;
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
            return Err(anyhow!(tr!(
                "Vault file not found: {}. Connect the disk, or press “Locate file” if you moved it",
                "File del Vault non trovato: {}. Collega il disco, o premi «Trova il file» se l'hai spostato",
                item.vault_path.display()
            )));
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

    /// Takes note of where a file of the Vault has been moved, and of the others moved with it.
    /// Returns how many were found.
    pub async fn locate_vault_item(&self, id: Uuid, file: &Path) -> Result<usize> {
        let _vault_guard = self.vault_op_lock.lock().await;
        let pending = complete_pending_vault_renames(&self.db)?;
        let items = self.db.list_vault_items()?;
        let item = items
            .iter()
            .find(|i| i.id == id)
            .ok_or_else(|| anyhow!(t("Vault item not found", "Elemento Vault non trovato")))?;
        if pending.contains(&item.vault_path) {
            return Err(anyhow!(tr!(
                "The Master Passphrase change is not finished for this file: put it back in {} first",
                "Il cambio della Master Passphrase non è finito per questo file: prima rimettilo in {}",
                item.dest_dir.display()
            )));
        }
        let file = std::fs::canonicalize(file)?;
        let is_taken = items
            .iter()
            .any(|i| i.id != id && i.vault_path == file && i.vault_path.exists());
        let same_name = file.file_name() == item.vault_path.file_name();
        // The name is enough; if it was changed, the size has to be right
        let is_right = file.is_file()
            && !is_taken
            && if item.content_encrypted {
                vault::encrypted_size_matches(&file, item.size_bytes)
                    .is_some_and(|same_size| same_name || same_size)
            } else {
                same_name || file.metadata()?.len() == item.size_bytes
            };
        if !is_right {
            return Err(anyhow!(tr!(
                "This is not the file {}",
                "Questo non è il file {}",
                item.vault_path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
            )));
        }
        let folder = file.parent().unwrap_or(Path::new("/")).to_path_buf();
        let mut found = 0;
        for item in &items {
            let moved_to = if item.id == id {
                file.clone()
            } else {
                let Some(name) = item.vault_path.file_name() else {
                    continue;
                };
                let path = folder.join(name);
                let is_moved = !item.vault_path.exists()
                    && !pending.contains(&item.vault_path)
                    && path.is_file()
                    && (!item.content_encrypted
                        || vault::encrypted_size_matches(&path, item.size_bytes).is_some());
                if !is_moved {
                    continue;
                }
                path
            };
            let mut moved = item.clone();
            moved.vault_path = moved_to;
            // Restored where it is now, not in the folder it was taken from
            moved.dest_dir.clone_from(&folder);
            self.db.insert_vault_item(&moved)?;
            found += 1;
        }
        // Remembers the encrypted folder it may have been moved into
        let _ = self.vault_containing(&folder);
        self.emit_vault_updated().await;
        Ok(found)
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
            return Err(anyhow!(t(
                "Enter the dedicated password of this file",
                "Inserisci la password dedicata di questo file"
            )));
        }
        if !self.requires_file_password(id).await {
            return Err(anyhow!(t(
                "This download does not use a dedicated password",
                "Questo download non usa una password dedicata"
            )));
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
            && !mounts::is_mounted(mount)
        {
            return Err(anyhow!(tr!(
                "the destination disk {} is not connected",
                "il disco di destinazione {} non è collegato",
                mount.display()
            )));
        }
        // `dest_dir` goes through the vault handle; `real` gives back the path to show and store
        let mapped_dest = vault_root.map_or_else(
            || record.dest_dir.clone(),
            |root| root.map(&record.dest_dir),
        );
        let dest_dir = mapped_dest.as_path();
        let real = |p: &Path| vault_root.map_or_else(|| p.to_path_buf(), |root| root.unmap(p));
        let privacy_mode = self.privacy_of(record).await;
        // Kept in RAM until the download is really over, so that a retry can still use it.
        let file_pw = self.file_passwords.lock().await.get(&download_id).cloned();
        if privacy_mode == PrivacyMode::VaultEncrypted
            && file_pw.is_none()
            && self.requires_file_password(download_id).await
        {
            return Err(anyhow!(file_password_missing()));
        }

        match privacy_mode {
            PrivacyMode::Off | PrivacyMode::Discreet => {
                let p = finalize_part_file(src_path, dest_dir, original_filename, conflict_policy)
                    .await?;
                Ok((real(&p), false))
            }
            PrivacyMode::VaultNames => {
                let key = self.master_key_for(download_id).await?;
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
                    let k = self.master_key_for(download_id).await?;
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

    async fn privacy_of(&self, record: &DownloadRecord) -> PrivacyMode {
        let general = self.settings.read().await.privacy.mode;
        record.privacy.unwrap_or(general)
    }

    async fn http_client(&self) -> Client {
        self.client.read().await.clone()
    }

    pub async fn snapshots(&self) -> Vec<DownloadSnapshot> {
        let general_privacy = self.settings.read().await.privacy.mode;
        let with_password: HashSet<Uuid> =
            self.file_passwords.lock().await.keys().copied().collect();
        let checksum_failed = self.checksum_failed.lock().await.clone();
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
                let privacy = e.record.privacy.unwrap_or(general_privacy);
                DownloadSnapshot {
                    privacy,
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
                    error_message: e
                        .record
                        .error_message
                        .clone()
                        .or_else(|| e.metrics.note.lock().unwrap().clone()),
                    priority: e.record.priority,
                    file_password_missing: privacy == PrivacyMode::VaultEncrypted
                        && e.record.requires_file_password
                        && !with_password.contains(&e.record.id),
                    vault_mount: e.record.vault_mount.clone(),
                    checksum_failed: checksum_failed.contains(&e.record.id),
                    servers: e.record.mirrors.len() as u32 + 1,
                    files: is_gallery(&e.record).then(|| e.metrics.files.load(Ordering::Relaxed)),
                }
            })
            .collect()
    }

    pub async fn test_debrid(&self, config: &DebridConfig) -> Result<String> {
        let client = self.http_client().await;
        debrid::test_connection(&client, config).await
    }

    /// Asks the server about a file. If the link is a Metalink, the answer is about the (first)
    /// file it describes.
    pub async fn probe_url(&self, url: &str, headers: &DownloadHeaders) -> Result<ProbeResult> {
        let mut found = self.probe_files(url, headers).await?;
        Ok(found.swap_remove(0))
    }

    /// A video or audio of a page that is a plain file: it needs neither yt-dlp nor ffmpeg.
    pub async fn probe_media_file(
        &self,
        url: &str,
        headers: &DownloadHeaders,
    ) -> Option<ProbeResult> {
        if crate::ytdlp::is_media_url(url) {
            return None;
        }
        let probe = tokio::time::timeout(Duration::from_secs(15), self.probe_url(url, headers));
        let probe = probe.await.ok()?.ok()?;
        crate::watch::file_extension(&probe).map(|_| probe)
    }

    /// Like `probe_url`, with all the files of a Metalink. Never empty.
    async fn probe_files(&self, url: &str, headers: &DownloadHeaders) -> Result<Vec<ProbeResult>> {
        let probe = self.probe_http(url, headers).await?;
        if metalink::is_metalink(&probe.final_url, probe.content_type.as_deref()) {
            let mut found = Vec::new();
            for file in self.fetch_metalink(&probe.final_url, headers).await? {
                if let Some(p) = self.probe_mirrors(file).await {
                    found.push(p);
                }
            }
            if !found.is_empty() {
                return Ok(found);
            }
            warn!("No server of a Metalink answered: downloading the Metalink itself");
        }
        Ok(vec![probe])
    }

    async fn fetch_metalink(
        &self,
        url: &str,
        headers: &DownloadHeaders,
    ) -> Result<Vec<MetalinkFile>> {
        validate_http_url(url)?;
        let client = self.http_client().await;
        let resp = self
            .apply_headers(client.get(url), headers)
            .send()
            .await?
            .error_for_status()?;
        let mut body = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(part) = stream.next().await {
            body.extend_from_slice(&part?);
            if body.len() > metalink::MAX_BYTES {
                return Err(anyhow!(t(
                    "The Metalink is too large",
                    "Metalink troppo grande"
                )));
            }
        }
        metalink::parse(std::str::from_utf8(&body)?)
    }

    /// The first server that answers becomes the main one. No cookies are sent: they belong to
    /// the site of the Metalink.
    async fn probe_mirrors(&self, file: MetalinkFile) -> Option<ProbeResult> {
        let headers = DownloadHeaders::default();
        for url in &file.urls {
            let probe = tokio::time::timeout(METALINK_TIMEOUT, self.probe_http(url, &headers));
            let Ok(Ok(p)) = probe.await else { continue };
            if file.size.is_some() && p.total_size != file.size {
                continue;
            }
            return Some(ProbeResult {
                url: url.clone(),
                filename: file.name,
                mirrors: file.urls.iter().filter(|u| *u != url).cloned().collect(),
                checksum: file.checksum,
                ..p
            });
        }
        None
    }

    /// Sites that send each user to a different server often publish the whole list next to the
    /// file: use it for large files.
    async fn find_mirrors(&self, record: &DownloadRecord) -> Option<(Vec<String>, String)> {
        let original = Url::parse(record.checksum_url.as_deref()?).ok()?;
        let current = Url::parse(&record.url).ok()?;
        if !record.mirrors.is_empty()
            || !record.supports_ranges
            || record.total_size? < MIN_MIRRORED_SIZE
            || original.host_str() == current.host_str()
        {
            return None;
        }
        let list = format!("{original}.meta4");
        let headers = DownloadHeaders::default();
        let files = tokio::time::timeout(METALINK_TIMEOUT, self.fetch_metalink(&list, &headers))
            .await
            .ok()?
            .ok()?;
        let file = files.into_iter().find(|f| f.size == record.total_size)?;
        Some((file.urls, file.checksum?))
    }

    async fn probe_http(&self, url: &str, headers: &DownloadHeaders) -> Result<ProbeResult> {
        validate_http_url(url)?;
        if let Some(reason) = self.network_block() {
            return Err(anyhow!(reason));
        }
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
                            return Err(anyhow!(tr!(
                                "Server returned HTTP {}",
                                "Il server ha risposto HTTP {}",
                                r.status().as_u16()
                            )));
                        }
                    } else {
                        return Err(anyhow!(tr!(
                            "Server returned HTTP {}",
                            "Il server ha risposto HTTP {}",
                            r.status().as_u16()
                        )));
                    }
                }
                Err(e) => {
                    if let Ok(hr) = head_resp {
                        if hr.status().is_success() {
                            (hr.url().to_string(), hr.headers().clone(), hr.status())
                        } else {
                            return Err(anyhow!(tr!(
                                "Failed to probe URL: {e}",
                                "Impossibile analizzare l'indirizzo: {e}"
                            )));
                        }
                    } else {
                        return Err(anyhow!(tr!(
                            "Failed to probe URL: {e}",
                            "Impossibile analizzare l'indirizzo: {e}"
                        )));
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
        let filename = with_image_extension(filename, content_type.as_deref());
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
            mirrors: Vec::new(),
            checksum: None,
        })
    }

    pub async fn add_download(self: &Arc<Self>, params: AddDownloadParams) -> Result<Uuid> {
        let is_gallery = params
            .media_options
            .as_ref()
            .is_some_and(|o| o.mode == MediaMode::Gallery);
        let settings = self.settings.read().await.clone();
        let privacy = params.privacy.or_else(|| {
            let addresses = std::iter::once(&params.url)
                .chain(&params.headers.referer)
                .chain(params.probe.iter().flat_map(|p| [&p.url, &p.final_url]));
            settings.privacy_rule(addresses.map(String::as_str))
        });
        if is_gallery && privacy.unwrap_or(settings.privacy.mode).uses_vault() {
            return Err(anyhow!(t(
                "Galleries cannot be saved to the Vault: use a Cryptomator folder, a VeraCrypt volume or another privacy mode",
                "Le gallerie non si possono salvare nel Vault: usa una cartella Cryptomator, un volume VeraCrypt o un'altra modalità di privacy"
            )));
        }
        validate_http_url(&params.url)?;
        if privacy.is_some_and(PrivacyMode::uses_vault)
            && settings.privacy.master_salt.is_none()
            && params.file_password.as_ref().is_none_or(String::is_empty)
        {
            return Err(anyhow!(t(
                "Set a Master Passphrase first, in Settings → Privacy",
                "Prima imposta una Master Passphrase in Impostazioni → Privacy"
            )));
        }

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
            .or_else(|| self.missing_disk(&resolved_dest))
            .or_else(|| mounts::mount_containing(&resolved_dest).map(|m| m.mount_point));
        let part_path = match params.kind {
            DownloadKind::Http => partials_dir.join(format!("{id}.part")),
            DownloadKind::Media => partials_dir.join(format!("{id}-media")),
        };

        let checksum_url = integrity::checkable_url(
            std::iter::once(params.url.as_str()).chain(
                params
                    .probe
                    .iter()
                    .flat_map(|p| [p.url.as_str(), p.final_url.as_str()]),
            ),
        )
        .map(String::from);

        let (mirrors, declared_checksum) = params
            .probe
            .as_ref()
            .map(|p| (p.mirrors.clone(), p.checksum.clone()))
            .unwrap_or_default();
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

        // The cookies belong to the site of the Metalink, not to the servers it lists
        let headers = if declared_checksum.is_some() || !mirrors.is_empty() {
            DownloadHeaders {
                cookie: None,
                referer: None,
                extra: Default::default(),
                ..params.headers
            }
        } else {
            params.headers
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
            headers,
            total_size,
            downloaded_bytes: 0,
            etag,
            last_modified,
            supports_ranges: supports_ranges || params.kind == DownloadKind::Media,
            status,
            error_message: None,
            created_at: Utc::now().timestamp_millis(),
            priority: 0,
            expected_checksum: params
                .expected_checksum
                .filter(|s| !s.trim().is_empty())
                .or(declared_checksum),
            requires_file_password: file_password.is_some(),
            dest_mount,
            vault_mount,
            checksum_url,
            mirrors,
            privacy,
        };

        self.db.upsert_download(&record)?;

        let metrics = Arc::new(LiveMetrics::new(0, total_size));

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
                        | DownloadStatus::WaitingDisk
                        | DownloadStatus::WaitingNetwork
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
        self.checksum_failed.lock().await.remove(&id);
        self.checksum_waived.lock().await.remove(&id);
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
                            | DownloadStatus::WaitingDisk
                            | DownloadStatus::WaitingNetwork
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

    /// Moves to its destination a complete file that does not match its checksum.
    pub async fn keep_despite_checksum(self: &Arc<Self>, id: Uuid) -> Result<()> {
        if !self.checksum_failed.lock().await.contains(&id) {
            return Err(anyhow!(t(
                "This download has no checksum problem",
                "Nessun problema di checksum per questo download"
            )));
        }
        self.checksum_waived.lock().await.insert(id);
        self.resume(id).await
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
                .ok_or_else(|| anyhow!(t("Download not found", "Download non trovato")))?;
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
        self.follow_notify.notify_one();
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

            self.enforce_network_rules().await;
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

    /// Lets the downloads left from before start too.
    pub fn release_queue(&self) {
        if self.queue_from.swap(0, Ordering::SeqCst) != 0 {
            self.schedule_notify.notify_one();
        }
    }

    /// True while there is something that has to be completed before exiting.
    pub async fn has_pending_work(&self) -> bool {
        let queue_from = self.queue_from.load(Ordering::SeqCst);
        self.follows_busy()
            || self.entries.lock().await.values().any(|e| {
                let r = &e.record;
                match r.status {
                    DownloadStatus::Queued | DownloadStatus::WaitingNetwork => {
                        r.created_at >= queue_from
                    }
                    DownloadStatus::Probing
                    | DownloadStatus::Downloading
                    | DownloadStatus::Finalizing => true,
                    _ => false,
                }
            })
    }

    async fn schedule_next(self: &Arc<Self>) {
        if self.network_block().is_some() {
            return;
        }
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
            let queue_from = self.queue_from.load(Ordering::SeqCst);
            let mut queued: Vec<(Uuid, i32, i64)> = entries
                .values()
                .filter(|e| {
                    e.record.status == DownloadStatus::Queued
                        && e.record.created_at >= queue_from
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

    /// Analyses several links at once, keeping their order. A link that cannot be analysed (or
    /// takes too long) is returned anyway, with the name taken from its address.
    pub async fn grab_links(
        &self,
        urls: Vec<String>,
        headers: DownloadHeaders,
    ) -> Vec<GrabbedLink> {
        let jobs: Vec<_> = urls
            .iter()
            .map(|u| u.trim())
            .filter(|u| validate_http_url(u).is_ok())
            .map(|u| self.grab_link(u, &headers).boxed())
            .collect();
        futures_util::stream::iter(jobs)
            .buffered(GRAB_PARALLEL)
            .concat()
            .await
    }

    async fn grab_link(&self, url: &str, headers: &DownloadHeaders) -> Vec<GrabbedLink> {
        let is_media = ytdlp::is_media_url(url);
        let mut link = GrabbedLink {
            id: Uuid::new_v4(),
            url: url.to_string(),
            filename: sanitize_filename(&filename_from_url(url)),
            is_media,
            total_size: None,
            duration_secs: None,
            available_heights: Vec::new(),
            headers: headers.clone(),
            probe: None,
            selected: true,
            playlist_title: None,
        };
        if is_media {
            // Each analysis is a yt-dlp process: only a few at a time
            let Ok(_permit) = self.grab_media_slots.acquire().await else {
                return vec![link];
            };
            let probe = tokio::time::timeout(GRAB_MEDIA_TIMEOUT, self.probe_media(url, headers));
            match probe.await {
                Ok(Ok(media)) if media.is_playlist && !media.entries.is_empty() => {
                    let playlist = filename_from_title(&media.title);
                    return media
                        .entries
                        .into_iter()
                        .map(|entry| GrabbedLink {
                            id: Uuid::new_v4(),
                            url: entry.url,
                            filename: filename_from_title(&entry.title),
                            duration_secs: entry.duration_secs,
                            available_heights: media.available_heights.clone(),
                            playlist_title: Some(playlist.clone()),
                            ..link.clone()
                        })
                        .collect();
                }
                Ok(Ok(media)) => {
                    link.url = media.url;
                    link.filename = filename_from_title(&media.title);
                    link.duration_secs = media.duration_secs;
                    link.available_heights = media.available_heights;
                }
                Ok(Err(e)) => warn!("Media probe failed in LinkGrabber: {e}"),
                Err(_) => warn!("Media probe in LinkGrabber took too long"),
            }
        } else if let Ok(Ok(found)) =
            tokio::time::timeout(GRAB_HTTP_TIMEOUT, self.probe_files(url, headers)).await
        {
            return found
                .into_iter()
                .map(|p| GrabbedLink {
                    // After a redirect the cookies of the first site are not for the second
                    headers: if same_origin(url, &p.final_url) {
                        headers.clone()
                    } else {
                        DownloadHeaders {
                            cookie: None,
                            extra: Default::default(),
                            ..headers.clone()
                        }
                    },
                    id: Uuid::new_v4(),
                    url: p.final_url.clone(),
                    filename: p.filename.clone(),
                    total_size: p.total_size,
                    probe: Some(p),
                    ..link.clone()
                })
                .collect();
        }
        vec![link]
    }

    /// Saves what was learned about a download, without touching its status.
    async fn replace_record(&self, record: &DownloadRecord) {
        let mut entries = self.entries.lock().await;
        // Not there any more: cancelled meanwhile
        if let Some(e) = entries.get_mut(&record.id) {
            let status = e.record.status;
            e.record = record.clone();
            e.record.status = status;
            let _ = self.db.upsert_download(&e.record);
        }
    }

    /// Address from which a video player can read a download while it is still going on. Resumes
    /// it if needed.
    pub async fn watch(self: &Arc<Self>, id: Uuid) -> Result<String> {
        let status = {
            let entries = self.entries.lock().await;
            let e = entries.get(&id).ok_or_else(|| {
                anyhow!(t(
                    "The download is gone: maybe it has already finished",
                    "Il download non c'è più: forse è già terminato"
                ))
            })?;
            if e.record.kind != DownloadKind::Http || e.record.vault_mount.is_some() {
                return Err(anyhow!(t(
                    "This download can only be watched once finished",
                    "Questo download si può guardare solo quando è terminato"
                )));
            }
            e.record.status
        };
        if matches!(status, DownloadStatus::Paused | DownloadStatus::Error) {
            self.resume(id).await?;
        }
        let general_privacy = self.settings.read().await.privacy.mode;
        // The size and the partial file are known once it has started
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let entries = self.entries.lock().await;
            let e = entries.get(&id).ok_or_else(|| {
                anyhow!(t(
                    "The download has already finished: open it from its folder",
                    "Il download è già terminato: aprilo dalla cartella"
                ))
            })?;
            let started = matches!(
                e.record.status,
                DownloadStatus::Downloading | DownloadStatus::Finalizing
            );
            let Some(file) = started
                .then(|| std::fs::File::open(&e.record.part_path).ok())
                .flatten()
            else {
                continue;
            };
            // Players remember what they open
            let filename = match e.record.filename.rsplit_once('.') {
                Some((_, ext))
                    if e.record.privacy.unwrap_or(general_privacy) != PrivacyMode::Off =>
                {
                    format!("video.{ext}")
                }
                _ => e.record.filename.clone(),
            };
            let session = Session::new(
                filename,
                file,
                e.record.total_size,
                e.metrics.multi_part.load(Ordering::SeqCst),
                Arc::clone(&e.metrics),
            );
            e.metrics.playhead.follow(0);
            drop(entries);
            let server = self
                .watch_server
                .get_or_try_init(WatchServer::start)
                .await?;
            return server.add(session);
        }
        Err(anyhow!(t(
            "The download has not started yet: try again shortly",
            "Il download non è ancora partito: riprova tra poco"
        )))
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
            && self.privacy_of(&record).await == PrivacyMode::VaultEncrypted
            && !self.file_passwords.lock().await.contains_key(&id)
        {
            self.mark_error(id, DownloadStatus::Error, file_password_missing().into())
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

        if vault_root.is_none() {
            let dir = record.dest_dir.clone();
            let engine = Arc::clone(&self);
            let check =
                tokio::task::spawn_blocking(move || engine.folder_state(&dir).problem(&dir));
            // A network disk may never answer: the save at the end decides then
            if let Ok(Ok(Some(problem))) =
                tokio::time::timeout(Duration::from_secs(10), check).await
            {
                self.mark_error(id, DownloadStatus::Error, problem).await;
                return;
            }
        }

        if record.kind == DownloadKind::Media {
            self.run_media_download(record, metrics, vault_root).await;
            return;
        }

        // Step 1: Probe if we don't yet know size/range support
        if record.total_size.is_none() {
            let probe = tokio::select! {
                probe = self.probe_url(&record.url, &record.headers) => probe,
                () = metrics.cancelled() => {
                    self.persist_stopped(id).await;
                    return;
                }
            };
            match probe {
                Ok(probe) => {
                    record.url = probe.final_url;
                    // The name of a Metalink says nothing about the file it leads to
                    if record.filename.is_empty()
                        || record.filename == "download.bin"
                        || probe.checksum.is_some()
                        || !probe.mirrors.is_empty()
                    {
                        record.filename = sanitize_filename(&probe.filename);
                    }
                    record.mirrors = probe.mirrors;
                    if record.expected_checksum.is_none() {
                        record.expected_checksum = probe.checksum;
                    }
                    record.total_size = probe.total_size;
                    record.supports_ranges = probe.supports_ranges;
                    record.etag = probe.etag;
                    record.last_modified = probe.last_modified;
                    self.replace_record(&record).await;
                }
                Err(err) => {
                    warn!("Probe failed for {}: {}", record.url, err);
                    // Continue anyway; single-stream GET may still work
                }
            }
        }

        if let Some((mirrors, checksum)) = self.find_mirrors(&record).await {
            record.mirrors = mirrors;
            record.expected_checksum.get_or_insert(checksum);
            self.replace_record(&record).await;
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

        // Complete, but it did not match its checksum: accepted as it is, or downloaded again
        let waived = self.checksum_waived.lock().await.contains(&id);
        if self.checksum_failed.lock().await.remove(&id) && !waived {
            let _ = tokio::fs::remove_file(&work.part_path).await;
            let _ = self.db.save_chunks(id, &[]);
            let _ = self.db.set_vault_synced_bytes(id, 0);
            metrics.downloaded.store(0, Ordering::Relaxed);
        }

        let conns = self.settings.read().await.connections_per_download.max(1);
        // Encrypted folders are only written in order; disks, even encrypted, have no such limit.
        // Started with more connections: the file has holes, and only its parts tell where
        let has_parts = self.db.load_chunks(id).is_ok_and(|c| !c.is_empty());
        let result = if waived && work.part_path.exists() {
            Ok(())
        } else if record
            .vault_mount
            .as_deref()
            .is_none_or(|m| mounts::mount_containing(m).is_some_and(|m| m.is_encrypted_disk()))
            && record.supports_ranges
            && record.total_size.is_some_and(|s| s >= MIN_MULTI_CONN_SIZE)
            && (conns > 1 || has_parts)
        {
            metrics.multi_part.store(true, Ordering::SeqCst);
            self.download_multi_chunk(&work, &metrics, conns).await
        } else {
            self.download_single_stream(&work, &metrics).await
        };

        metrics.active_chunks.store(0, Ordering::Relaxed);
        metrics.speed_bps.store(0, Ordering::Relaxed);
        let is_complete = result.is_ok() && !metrics.cancel_flag.load(Ordering::SeqCst);
        metrics.completed.store(is_complete, Ordering::SeqCst);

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

                let expected = if waived {
                    None
                } else if record.expected_checksum.is_some() {
                    record.expected_checksum.clone()
                } else if let Some(url) = &record.checksum_url
                    && self.settings.read().await.auto_verify_checksum
                    && let Ok(url) = Url::parse(url)
                {
                    let client = self.http_client().await;
                    integrity::find_published_checksum(&client, &url).await
                } else {
                    None
                };
                let checksum_verified = if let Some(expected) = &expected {
                    match verify_file_checksum(&work.part_path, expected).await {
                        Ok(()) => Some(true),
                        Err(e) => {
                            error!("Checksum mismatch for {}: {}", record.filename, e);
                            self.checksum_failed.lock().await.insert(id);
                            // One of the servers may have a different file: next time only the
                            // main one is used
                            if !record.mirrors.is_empty() {
                                record.mirrors.clear();
                                self.replace_record(&record).await;
                            }
                            self.mark_error(id, DownloadStatus::Error, e.to_string())
                                .await;
                            return;
                        }
                    }
                } else {
                    None
                };

                let conflict_policy = self.settings.read().await.conflict_policy;
                let privacy_mode = self.privacy_of(&record).await;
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
                        self.checksum_waived.lock().await.remove(&id);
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
                            t("Protected file", "File protetto").into()
                        };
                        self.emit_event(DaemonEvent::DownloadCompleted {
                            private: privacy_mode != PrivacyMode::Off,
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
                        self.mark_error(
                            id,
                            DownloadStatus::Error,
                            folders::save_error(&record.dest_dir, &e),
                        )
                        .await;
                    }
                }
            }
            Err(DownloadFailure::LinkExpired(msg)) => {
                self.mark_error(id, DownloadStatus::LinkExpired, msg).await;
            }
            Err(
                DownloadFailure::Transient(msg)
                | DownloadFailure::Other(msg)
                | DownloadFailure::Local(msg),
            ) => {
                self.mark_error(id, DownloadStatus::Error, msg).await;
            }
        }
    }

    async fn run_gallery_download(
        self: Arc<Self>,
        record: DownloadRecord,
        metrics: Arc<LiveMetrics>,
        vault_root: Option<MountRoot>,
        options: &MediaOptions,
        mut cancel_rx: watch::Receiver<bool>,
    ) {
        let id = record.id;
        let dest = match &vault_root {
            Some(root) => root.map(&record.dest_dir),
            None => record.dest_dir.clone(),
        };
        let result = match std::fs::create_dir_all(&dest) {
            Ok(()) => {
                gallery::download(
                    &record.url,
                    &dest,
                    options,
                    self.limiter.get_limit(),
                    &self.media_context().await,
                    gallery::GalleryProgress {
                        files: &metrics.files,
                        downloaded: &metrics.downloaded,
                        speed_bps: &metrics.speed_bps,
                        note: &metrics.note,
                        cancel_flag: &metrics.cancel_flag,
                        cancel_rx: &mut cancel_rx,
                    },
                )
                .await
            }
            Err(e) => Err(anyhow!(folders::save_error(&record.dest_dir, &e.into()))),
        };
        metrics.active_chunks.store(0, Ordering::Relaxed);
        metrics.speed_bps.store(0, Ordering::Relaxed);
        *metrics.note.lock().unwrap() = None;
        if metrics.delete_on_cancel.load(Ordering::SeqCst) {
            return;
        }
        match result {
            _ if metrics.cancel_flag.load(Ordering::SeqCst) => self.persist_stopped(id).await,
            Ok(None) => self.persist_stopped(id).await,
            Ok(Some(first)) => {
                let _ = self.db.delete_download(id);
                self.entries.lock().await.remove(&id);
                let files = metrics.files.load(Ordering::Relaxed);
                self.emit_event(DaemonEvent::DownloadCompleted {
                    private: self.privacy_of(&record).await != PrivacyMode::Off,
                    id,
                    filename: tr!("{} ({files} files)", "{} ({files} file)", record.filename),
                    dest_path: record.dest_dir.join(first),
                    total_bytes: metrics.downloaded.load(Ordering::Relaxed),
                    checksum_verified: None,
                });
                self.check_post_queue_action().await;
            }
            Err(e) => {
                self.mark_error(id, DownloadStatus::Error, e.to_string())
                    .await;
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

        if self.network_block().is_some() {
            // The rules changed while starting: the next tick puts it on hold
            self.persist_stopped(id).await;
            return;
        }
        let context = self.media_context().await;
        let speed_limit = self.limiter.get_limit();
        let conflict_policy = self.settings.read().await.conflict_policy;
        let options = record.media_options.clone().unwrap_or_default();
        let mut cancel_rx = metrics.cancel_tx.subscribe();
        if metrics.cancel_flag.load(Ordering::SeqCst) {
            self.persist_stopped(id).await;
            return;
        }
        metrics.active_chunks.store(1, Ordering::Relaxed);
        if options.mode == MediaMode::Gallery {
            self.run_gallery_download(record, metrics, vault_root, &options, cancel_rx)
                .await;
            return;
        }

        let res = ytdlp::download_media_to_partial_dir(
            &record.url,
            &record.filename,
            &work_dir,
            &record.headers,
            &options,
            speed_limit,
            &context,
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
                let privacy_mode = self.privacy_of(&record).await;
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
                                    tr!(
                                        "Video saved, but not the subtitles: {e}",
                                        "Video salvato, ma non i sottotitoli: {e}"
                                    ),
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
                            t("Protected file", "File protetto").into()
                        };
                        self.emit_event(DaemonEvent::DownloadCompleted {
                            private: privacy_mode != PrivacyMode::Off,
                            id,
                            filename: notif_name,
                            dest_path: final_path,
                            total_bytes: total,
                            checksum_verified: None,
                        });
                        self.check_post_queue_action().await;
                    }
                    Err(e) => {
                        self.mark_error(
                            id,
                            DownloadStatus::Error,
                            folders::save_error(&record.dest_dir, &e),
                        )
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
                s @ (DownloadStatus::WaitingVault
                | DownloadStatus::WaitingDisk
                | DownloadStatus::WaitingNetwork
                | DownloadStatus::Queued) => s,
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
        // Same for a disk
        let dest_mount = self
            .entries
            .lock()
            .await
            .get(&id)
            .and_then(|e| e.record.dest_mount.clone());
        if status == DownloadStatus::Error
            && let Some(mount) = dest_mount
            && !mounts::is_mounted(&mount)
        {
            if let Some(e) = self.entries.lock().await.get(&id) {
                *e.metrics.note.lock().unwrap() = None;
            }
            self.set_waiting(id, DownloadStatus::WaitingDisk, &disk_message(&mount))
                .await;
            self.mounts_recheck.store(true, Ordering::Relaxed);
            return;
        }
        // Same for a failure caused by the VPN going down before the rules noticed
        let settings = self.settings.read().await.clone();
        if settings.vpn_only
            && let NetworkState::Blocked(reason) =
                network_state(&settings, self.metered.load(Ordering::Relaxed))
        {
            self.set_waiting(id, DownloadStatus::WaitingNetwork, &reason)
                .await;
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
            std::fs::create_dir_all(parent).map_err(|e| {
                DownloadFailure::Other(tr!(
                    "Cannot create partials dir: {e}",
                    "Impossibile creare la cartella dei file parziali: {e}"
                ))
            })?;
        }

        // A partial file that was removed or cut has nothing to resume
        let is_intact = std::fs::metadata(&record.part_path).is_ok_and(|m| m.len() == total_size);
        let in_vault = record.vault_mount.is_some();
        // Open and pre-allocate .part file (keep existing bytes for resume!)
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&record.part_path)
            .map_err(|e| {
                DownloadFailure::Other(tr!(
                    "Cannot open part file: {e}",
                    "Impossibile aprire il file parziale: {e}"
                ))
            })?;
        file.set_len(total_size).map_err(|e| {
            DownloadFailure::Other(tr!(
                "Cannot pre-allocate part file: {e}",
                "Impossibile riservare lo spazio per il file: {e}"
            ))
        })?;
        let shared_file = Arc::new(file);

        // Load existing chunks for resume, or create fresh chunks
        let mut chunks = self
            .db
            .load_chunks(record.id)
            .map_err(|e| DownloadFailure::Other(e.to_string()))?;
        if !is_intact {
            chunks.clear();
        }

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

        let pieces = Arc::new(Pieces::new(
            record.id,
            Arc::clone(&self.db),
            chunks,
            !in_vault,
        ));
        *metrics.pieces.lock().unwrap() = Some(Arc::clone(&pieces));
        // Without a checksum there is no way to notice a server with a different file
        let mirrors = if record.expected_checksum.is_some() {
            record.mirrors.as_slice()
        } else {
            &[]
        };
        let job = Arc::new(ChunkJob {
            client: self.http_client().await,
            db: Arc::clone(&self.db),
            limiter: Arc::clone(&self.limiter),
            file: Arc::clone(&shared_file),
            metrics: Arc::clone(metrics),
            record: record.clone(),
            sources: Sources::new(&record.url, mirrors),
        });
        let mut handles = Vec::new();

        for _ in 0..num_conns {
            let job = Arc::clone(&job);
            let pieces = Arc::clone(&pieces);
            handles.push(tokio::spawn(async move {
                let metrics = &job.metrics;
                metrics.active_chunks.fetch_add(1, Ordering::Relaxed);
                let mut outcome = Ok(());
                while let Some(piece) = pieces.take(&metrics.playhead).await {
                    let result = job.download_with_retry(&piece).await;
                    pieces.release(&piece);
                    if metrics.cancel_flag.load(Ordering::SeqCst) {
                        break;
                    }
                    if result.is_err() {
                        outcome = result;
                        break;
                    }
                }
                metrics.active_chunks.fetch_sub(1, Ordering::Relaxed);
                outcome
            }));
        }

        let checkpoints = in_vault.then(|| {
            let (pieces, file) = (Arc::clone(&pieces), Arc::clone(&shared_file));
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(VAULT_CHECKPOINT_INTERVAL).await;
                    pieces.save_synced(&file).await;
                }
            })
        });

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
        if let Some(task) = checkpoints {
            // Waited for: it holds the file, and the disk could not be closed
            task.abort();
            let _ = task.await;
            pieces.save_synced(&shared_file).await;
        } else {
            pieces.save().await;
        }
        let snapshot = pieces.states().await;
        let total_dl: u64 = snapshot.iter().map(|c| c.downloaded()).sum();
        let all_chunks_complete = snapshot
            .iter()
            .all(|c| c.done && c.current_byte > c.end_byte)
            && total_dl == total_size;
        if all_chunks_complete {
            // A connection may have given up on a part that another one completed
            return Ok(());
        }

        if let Some(err) = first_err {
            return Err(err);
        }

        if !metrics.cancel_flag.load(Ordering::SeqCst) && !all_chunks_complete {
            return Err(DownloadFailure::Other(
                t(
                    "Incomplete download: some parts did not reach the expected size",
                    "Download incompleto: alcuni blocchi non hanno raggiunto la dimensione attesa",
                )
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
            std::fs::create_dir_all(parent).map_err(|e| {
                DownloadFailure::Other(tr!(
                    "Cannot create partials dir: {e}",
                    "Impossibile creare la cartella dei file parziali: {e}"
                ))
            })?;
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

        let resp = tokio::select! {
            resp = req.send() => resp,
            () = metrics.cancelled() => return Ok(()),
        }
        .map_err(|e| {
            DownloadFailure::Transient(tr!("Request failed: {e}", "Richiesta fallita: {e}"))
        })?;

        let status = resp.status();
        if matches!(
            status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
        ) {
            return Err(DownloadFailure::LinkExpired(tr!(
                "Server returned HTTP {} (link may have expired)",
                "Il server ha risposto HTTP {} (il link potrebbe essere scaduto)",
                status.as_u16()
            )));
        }
        if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(DownloadFailure::Transient(tr!(
                "Server returned HTTP {}",
                "Il server ha risposto HTTP {}",
                status.as_u16()
            )));
        }
        if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
            return Err(DownloadFailure::Other(tr!(
                "Server returned HTTP {}",
                "Il server ha risposto HTTP {}",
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
            .map_err(|e| {
                DownloadFailure::Other(tr!(
                    "Cannot open part file: {e}",
                    "Impossibile aprire il file parziale: {e}"
                ))
            })?;
        if in_vault {
            file.set_len(offset).map_err(|e| {
                DownloadFailure::Other(tr!(
                    "Cannot trim part file: {e}",
                    "Impossibile accorciare il file parziale: {e}"
                ))
            })?;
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
                    file.write_all_at(&bytes, offset).map_err(|e| {
                        DownloadFailure::Other(tr!(
                            "Disk write error: {e}",
                            "Errore di scrittura sul disco: {e}"
                        ))
                    })?;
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
                    return Err(DownloadFailure::Transient(tr!(
                        "Stream error: {e}",
                        "Connessione interrotta: {e}"
                    )));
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
            return Err(DownloadFailure::Transient(tr!(
                "The connection was closed too early ({offset} / {expected_total} bytes)",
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
        for (name, value) in &headers.extra {
            req = req.header(name, value);
        }
        req
    }
}

enum DownloadFailure {
    LinkExpired(String),
    Transient(String),
    Other(String),
    /// Not the server's fault: another one would not help.
    Local(String),
}

/// What the connections of a download share.
struct ChunkJob {
    client: Client,
    db: Arc<Database>,
    limiter: Arc<BandwidthLimiter>,
    file: Arc<std::fs::File>,
    metrics: Arc<LiveMetrics>,
    record: DownloadRecord,
    sources: Sources,
}

impl ChunkJob {
    async fn download_with_retry(&self, chunk: &Piece) -> std::result::Result<(), DownloadFailure> {
        let cancelled = || self.metrics.cancel_flag.load(Ordering::SeqCst);
        // Each of the other servers is worth one more attempt
        let others = self.sources.count() - 1;
        let mut attempt = 0usize;
        loop {
            let source = self.sources.pick();
            let result = self.download_once(chunk, source).await;
            self.sources.release(source, result.is_err());
            let msg = match result {
                Ok(()) => return Ok(()),
                Err(e @ DownloadFailure::Local(_)) => return Err(e),
                Err(DownloadFailure::Transient(msg)) if attempt < MAX_RETRY_ATTEMPTS + others => {
                    msg
                }
                Err(DownloadFailure::Other(msg) | DownloadFailure::LinkExpired(msg))
                    if attempt < others =>
                {
                    msg
                }
                Err(DownloadFailure::Transient(msg)) => return Err(DownloadFailure::Other(msg)),
                Err(e) => return Err(e),
            };
            if cancelled() {
                return Ok(());
            }
            // Another server can be tried at once, the same one needs some time
            let delay = match attempt.checked_sub(others) {
                Some(n) => RETRY_BACKOFF_SECS[n.min(RETRY_BACKOFF_SECS.len() - 1)],
                None => 0,
            };
            attempt += 1;
            warn!(
                "Chunk {} error (retry {}/{} in {}s): {}",
                chunk.index,
                attempt,
                MAX_RETRY_ATTEMPTS + others,
                delay,
                msg
            );
            tokio::time::sleep(Duration::from_secs(delay)).await;
            if cancelled() {
                return Ok(());
            }
        }
    }

    /// In a vault the progress is saved by the checkpoints instead.
    fn save_progress(&self, chunk: &Piece) {
        if self.record.vault_mount.is_none() {
            let _ = self.db.update_chunk(self.record.id, &chunk.to_state());
        }
    }

    /// Returns `Ok` with the part unfinished if the download is stopped or the player jumped.
    async fn download_once(
        &self,
        chunk: &Piece,
        source: usize,
    ) -> std::result::Result<(), DownloadFailure> {
        let Self {
            limiter,
            file,
            metrics,
            record,
            ..
        } = self;
        let url = self.sources.url(source);
        let is_mirror = source > 0;
        let jumps = metrics.playhead.jumps();
        let cur_start = chunk.position();
        let cur_end = chunk.last();
        if cur_start > cur_end {
            chunk.done.store(true, Ordering::Relaxed);
            return Ok(());
        }

        let mut req = self.client.get(url).header(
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
            .filter(|s| !is_mirror && !s.trim().is_empty())
        {
            req = req.header(COOKIE, cookie);
        }
        if let Some(referer) = record
            .headers
            .referer
            .as_deref()
            .filter(|s| !is_mirror && !s.trim().is_empty())
        {
            req = req.header(REFERER, referer);
        }
        for (name, value) in record.headers.extra.iter().filter(|_| !is_mirror) {
            req = req.header(name, value);
        }

        req = req.header(RANGE, format!("bytes={cur_start}-{cur_end}"));
        // The version tag of a server means nothing to the others
        let version = record.etag.as_ref().or(record.last_modified.as_ref());
        if let Some(version) = version.filter(|_| !is_mirror) {
            req = req.header(IF_RANGE, version.as_str());
        }

        let resp = tokio::select! {
            resp = req.send() => resp,
            () = metrics.cancelled() => return Ok(()),
        }
        .map_err(|e| {
            DownloadFailure::Transient(tr!(
                "Chunk {} request failed: {e}",
                "Blocco {}: richiesta fallita: {e}",
                chunk.index
            ))
        })?;

        let status = resp.status();
        if matches!(
            status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
        ) {
            return Err(DownloadFailure::LinkExpired(tr!(
                "HTTP {} (link expired or auth required)",
                "HTTP {} (link scaduto o accesso richiesto)",
                status.as_u16()
            )));
        }
        if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(DownloadFailure::Transient(tr!(
                "Chunk {} returned HTTP {}",
                "Blocco {}: il server ha risposto HTTP {}",
                chunk.index,
                status.as_u16()
            )));
        }
        if status != StatusCode::PARTIAL_CONTENT {
            if status == StatusCode::OK {
                return Err(DownloadFailure::Other(tr!(
                    "Part {} refused: the server replied HTTP 200 instead of 206 Partial Content (file changed or Range not supported)",
                    "Chunk {} rifiutato: il server ha risposto HTTP 200 invece di 206 Partial Content (file modificato o Range non supportato)",
                    chunk.index
                )));
            }
            return Err(DownloadFailure::Other(tr!(
                "Chunk {} returned HTTP {}",
                "Blocco {}: il server ha risposto HTTP {}",
                chunk.index,
                status.as_u16()
            )));
        }
        if let Some(cr) = resp
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
        {
            let expected_prefix = format!("bytes {cur_start}-");
            let same_size = record
                .total_size
                .is_none_or(|size| cr.trim().ends_with(&format!("/{size}")));
            if !cr.trim().starts_with(&expected_prefix) || (is_mirror && !same_size) {
                return Err(DownloadFailure::Other(tr!(
                    "Part {}: unexpected Content-Range: {}",
                    "Chunk {} Content-Range inatteso: {}",
                    chunk.index,
                    cr
                )));
            }
        }

        let mut stream = resp.bytes_stream();
        let has_alternatives = self.sources.count() > 1;
        let mut cancel_rx = metrics.cancel_tx.subscribe();
        if metrics.cancel_flag.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut last_flush = Instant::now();

        loop {
            let next = tokio::select! {
                _ = cancel_rx.changed() => {
                    if metrics.cancel_flag.load(Ordering::SeqCst) {
                        self.save_progress(chunk);
                        return Ok(());
                    }
                    continue;
                }
                item = stream.next() => item,
                () = tokio::time::sleep(STALLED_MIRROR), if has_alternatives => {
                    self.save_progress(chunk);
                    return Err(DownloadFailure::Transient(t("The server has stopped sending data", "Il server non invia più dati").into()));
                }
            };

            match next {
                Some(Ok(bytes)) => {
                    if bytes.is_empty() {
                        continue;
                    }
                    limiter.acquire(bytes.len()).await;

                    // Re-read end_byte dynamically in case another worker stole our tail!
                    let cur = chunk.position();
                    let end = chunk.last();
                    if cur > end {
                        break;
                    }

                    let max_writable = ((end - cur) + 1) as usize;
                    let slice = &bytes[..bytes.len().min(max_writable)];

                    file.write_all_at(slice, cur).map_err(|e| {
                        DownloadFailure::Local(tr!(
                            "Disk write error: {e}",
                            "Errore di scrittura sul disco: {e}"
                        ))
                    })?;

                    let next_cur = cur + slice.len() as u64;
                    chunk.current.store(next_cur, Ordering::Relaxed);
                    metrics
                        .downloaded
                        .fetch_add(slice.len() as u64, Ordering::Relaxed);

                    if last_flush.elapsed() >= Duration::from_millis(500) {
                        self.save_progress(chunk);
                        last_flush = Instant::now();
                    }

                    if next_cur > chunk.last() {
                        break;
                    }
                    if metrics.playhead.jumps() != jumps && metrics.playhead.is_far_from(next_cur) {
                        self.save_progress(chunk);
                        return Ok(());
                    }
                }
                Some(Err(e)) => {
                    self.save_progress(chunk);
                    return Err(DownloadFailure::Transient(tr!(
                        "Chunk {} stream error: {e}",
                        "Blocco {}: connessione interrotta: {e}",
                        chunk.index
                    )));
                }
                None => break,
            }
        }

        let cur = chunk.position();
        let end = chunk.last();
        if cur > end {
            chunk.done.store(true, Ordering::Relaxed);
            self.save_progress(chunk);
            Ok(())
        } else if metrics.cancel_flag.load(Ordering::SeqCst) {
            self.save_progress(chunk);
            Ok(())
        } else {
            self.save_progress(chunk);
            Err(DownloadFailure::Transient(tr!(
                "Part {} closed too early (EOF at {cur}/{end})",
                "Chunk {} chiuso prematuramente (EOF a {cur}/{end})",
                chunk.index
            )))
        }
    }
}

/// Verifies a downloaded file against an expected SHA256 or MD5 checksum.
/// Uses native `ring::digest::SHA256` for SHA256 (zero external process) and `md5sum` for MD5.
async fn verify_file_checksum(path: &Path, expected_raw: &str) -> Result<()> {
    let trimmed = expected_raw.trim().to_ascii_lowercase();
    let (kind, hex) = match trimmed.split_once(':') {
        Some((kind, hex)) => (kind, hex.trim()),
        None => (
            match trimmed.len() {
                128 => "sha512",
                64 => "sha256",
                32 => "md5",
                _ => "",
            },
            trimmed.as_str(),
        ),
    };
    let algorithm = match kind {
        "sha512" => Some(&ring::digest::SHA512),
        "sha256" => Some(&ring::digest::SHA256),
        "md5" => None,
        _ => {
            return Err(anyhow!(t(
                "Invalid checksum format (use 64 hex characters for SHA256, 128 for SHA512 or 32 for MD5)",
                "Formato checksum non valido (usa 64 caratteri hex per SHA256, 128 per SHA512 o 32 per MD5)"
            )));
        }
    };

    let mut file = std::fs::File::open(path)?;
    let actual_hex = if let Some(algorithm) = algorithm {
        tokio::task::spawn_blocking(move || -> Result<String> {
            use std::io::Read;
            let mut ctx = ring::digest::Context::new(algorithm);
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                ctx.update(&buf[..n]);
            }
            Ok(vault::hex_encode(ctx.finish().as_ref()))
        })
        .await
        .map_err(|e| anyhow!("Checksum task failed: {e}"))??
    } else {
        // Through stdin: a path that goes through a vault handle means nothing to another process
        let output = tokio::process::Command::new("md5sum")
            .stdin(file)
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

    if actual_hex != hex {
        return Err(anyhow!(tr!(
            "The downloaded file is corrupted or different from the published one: expected checksum {}…, computed {}…",
            "Il file scaricato è corrotto o diverso da quello pubblicato: checksum atteso {}…, calcolato {}…",
            hex.get(..12).unwrap_or(hex),
            &actual_hex[..actual_hex.len().min(12)]
        )));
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

fn is_gallery(record: &DownloadRecord) -> bool {
    record
        .media_options
        .as_ref()
        .is_some_and(|o| o.mode == MediaMode::Gallery)
}

fn same_origin(a: &str, b: &str) -> bool {
    match (Url::parse(a), Url::parse(b)) {
        (Ok(a), Ok(b)) => a.origin() == b.origin(),
        _ => false,
    }
}

/// Many sites serve images from addresses with no extension, or with one that no program knows.
fn with_image_extension(filename: String, content_type: Option<&str>) -> String {
    let kind = content_type.unwrap_or("").split(';').next().unwrap_or("");
    let ext = match kind.trim() {
        "image/jpeg" => "jpg",
        "image/png" => "png",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/avif" => "avif",
        _ => return filename,
    };
    match filename.rsplit_once('.') {
        Some((stem, "pnj" | "gifv" | "bin")) => format!("{stem}.{ext}"),
        Some((_, old)) if (1..=5).contains(&old.len()) => filename,
        _ => format!("{filename}.{ext}"),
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

/// Name of a file from the title of a page: a `/` in it does not separate folders.
pub fn filename_from_title(title: &str) -> String {
    let title = title.replace(['/', '\\'], "-");
    let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
    sanitize_filename(&title)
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
                privacy: None,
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
