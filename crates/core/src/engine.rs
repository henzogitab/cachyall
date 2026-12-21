use crate::config::AppPaths;
use crate::db::Database;
use crate::debrid;
use crate::models::{
    AddDownloadParams, ChunkState, ConflictPolicy, DaemonEvent, DebridConfig, DebridProvider,
    DownloadHeaders, DownloadKind, DownloadRecord, DownloadSnapshot, DownloadStatus, GrabbedLink,
    MediaOptions, PostQueueAction, ProbeResult, ScheduleConfig, Settings,
};
use crate::throttle::BandwidthLimiter;
use crate::ytdlp;
use anyhow::{Context, Result, anyhow};
use chrono::{Local, Timelike, Utc};
use futures_util::StreamExt;
use reqwest::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, COOKIE, ETAG,
    IF_RANGE, LAST_MODIFIED, RANGE, REFERER, USER_AGENT,
};
use reqwest::{Client, StatusCode};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock, broadcast, watch};
use tracing::{error, info, warn};
use url::Url;
use uuid::Uuid;

const DEFAULT_USER_AGENT: &str =
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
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
    entries: Mutex<HashMap<Uuid, DownloadEntry>>,
    events_tx: broadcast::Sender<DaemonEvent>,
    schedule_notify: tokio::sync::Notify,
}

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

impl DownloadEngine {
    pub fn new(paths: &AppPaths) -> Result<Arc<Self>> {
        paths.ensure_dirs()?;
        let db = Arc::new(Database::open(&paths.db_path)?);
        db.recover_interrupted()?;

        let settings = db.load_settings(paths)?;
        std::fs::create_dir_all(&settings.partials_dir)?;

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

    pub async fn update_settings(&self, new_settings: Settings) -> Result<()> {
        std::fs::create_dir_all(&new_settings.partials_dir)?;
        let new_client = build_http_client(new_settings.proxy_url.as_deref())?;
        self.db.save_settings(&new_settings)?;
        self.limiter.set_limit(new_settings.speed_limit_bps);
        *self.client.write().await = new_client;
        *self.settings.write().await = new_settings.clone();
        self.emit_event(DaemonEvent::SettingsUpdated {
            settings: new_settings,
        });
        Ok(())
    }

    async fn http_client(&self) -> Client {
        self.client.read().await.clone()
    }

    pub async fn snapshots(&self) -> Vec<DownloadSnapshot> {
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
                }
            })
            .collect()
    }

    pub async fn test_debrid(&self, config: &DebridConfig) -> Result<String> {
        let client = self.http_client().await;
        debrid::test_connection(&client, config).await
    }

    pub async fn probe_url(&self, url: &str, headers: &DownloadHeaders) -> Result<ProbeResult> {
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
                let looks_dynamic = is_dynamic_script_url(r.url().as_str()) || r.url().query().is_some();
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
            {
                if let Some(total_str) = cr.rsplit('/').next() {
                    if let Ok(parsed) = total_str.parse::<u64>() {
                        total_size = Some(parsed);
                    }
                }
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
        let settings = self.settings.read().await.clone();
        std::fs::create_dir_all(&settings.partials_dir)?;

        let id = Uuid::new_v4();
        let dest_dir = params
            .dest_dir
            .unwrap_or_else(|| settings.default_download_dir.clone());
        let part_path = match params.kind {
            DownloadKind::Http => settings.partials_dir.join(format!("{id}.part")),
            DownloadKind::Media => settings.partials_dir.join(format!("{id}-media")),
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
        });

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
        {
            let mut entries = self.entries.lock().await;
            if let Some(entry) = entries.get_mut(&id) {
                if matches!(
                    entry.record.status,
                    DownloadStatus::Paused | DownloadStatus::Error | DownloadStatus::LinkExpired
                ) {
                    entry.record.status = DownloadStatus::Queued;
                    entry.record.error_message = None;
                    entry.metrics.cancel_flag.store(false, Ordering::SeqCst);
                    let _ = entry.metrics.cancel_tx.send(false);
                    self.db.update_download_progress(
                        id,
                        entry.metrics.downloaded.load(Ordering::Relaxed),
                        DownloadStatus::Queued,
                        None,
                    )?;
                }
            }
        }
        self.schedule_next().await;
        Ok(())
    }

    pub async fn cancel(&self, id: Uuid) -> Result<()> {
        let removed = {
            let mut entries = self.entries.lock().await;
            if let Some(entry) = entries.remove(&id) {
                entry.metrics.delete_on_cancel.store(true, Ordering::SeqCst);
                entry.metrics.cancel_flag.store(true, Ordering::SeqCst);
                let _ = entry.metrics.cancel_tx.send(true);
                Some(entry.record.part_path)
            } else {
                None
            }
        };

        // Zero-history policy: remove immediately from SQLite and delete .part file/dir
        self.db.delete_download(id)?;
        if let Some(part_path) = removed {
            if part_path.is_dir() {
                let _ = tokio::fs::remove_dir_all(&part_path).await;
            } else {
                let _ = tokio::fs::remove_file(&part_path).await;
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
                        DownloadStatus::Paused | DownloadStatus::Error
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
            entry.metrics.cancel_flag.store(false, Ordering::SeqCst);
            let _ = entry.metrics.cancel_tx.send(false);
            self.db.upsert_download(&entry.record)?;
        }
        self.schedule_next().await;
        Ok(())
    }

    pub async fn shutdown(&self) {
        let _ = self.pause_all().await;
        // Brief grace window for active workers to flush their chunk progress to SQLite
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    async fn monitor_loop(self: Arc<Self>) {
        let mut last_bytes: HashMap<Uuid, u64> = HashMap::new();
        let mut last_tick = Instant::now();
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        let mut sleep_inhibitor: Option<tokio::process::Child> = None;

        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = self.schedule_notify.notified() => {
                    self.schedule_next().await;
                    continue;
                }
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
            } else if !has_active {
                if let Some(mut child) = sleep_inhibitor.take() {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                }
            }

            self.emit_event(DaemonEvent::Snapshot {
                downloads: snapshots,
                total_speed_bps: total_speed,
            });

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
        let to_start: Vec<Uuid> = {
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
                .filter(|e| e.record.status == DownloadStatus::Queued)
                .map(|e| (e.record.id, e.record.priority, e.record.created_at))
                .collect();
            queued.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.cmp(&b.2)));

            let mut started = Vec::new();
            for (id, _, _) in queued.into_iter().take(slots) {
                if let Some(entry) = entries.get_mut(&id) {
                    entry.record.status = DownloadStatus::Probing;
                    entry.metrics.cancel_flag.store(false, Ordering::SeqCst);
                    let _ = entry.metrics.cancel_tx.send(false);
                    started.push(id);
                }
            }
            started
        };

        for id in to_start {
            let engine = Arc::clone(self);
            tokio::spawn(async move {
                engine.clone().run_download(id).await;
                engine.schedule_notify.notify_one();
            });
        }
    }

    pub async fn grab_links(&self, urls: Vec<String>, headers: DownloadHeaders) -> Vec<GrabbedLink> {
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

        if record.kind == DownloadKind::Media {
            self.run_media_download(record, metrics).await;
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
                        e.record = record.clone();
                    }
                }
                Err(err) => {
                    warn!("Probe failed for {}: {}", record.url, err);
                    // Continue anyway; single-stream GET may still work
                }
            }
        }

        if metrics.cancel_flag.load(Ordering::SeqCst) {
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

        let conns = self.settings.read().await.connections_per_download.max(1);
        let result = if record.supports_ranges
            && record.total_size.is_some_and(|s| s >= MIN_MULTI_CONN_SIZE)
            && conns > 1
        {
            self.download_multi_chunk(&record, &metrics, conns).await
        } else {
            self.download_single_stream(&record, &metrics).await
        };

        metrics.active_chunks.store(0, Ordering::Relaxed);
        metrics.speed_bps.store(0, Ordering::Relaxed);

        if metrics.delete_on_cancel.load(Ordering::SeqCst) {
            let _ = tokio::fs::remove_file(&record.part_path).await;
            return;
        }

        if metrics.cancel_flag.load(Ordering::SeqCst) {
            // Paused by user
            let downloaded = metrics.downloaded.load(Ordering::Relaxed);
            let _ = self
                .db
                .update_download_progress(id, downloaded, DownloadStatus::Paused, None);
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
                    match verify_file_checksum(&record.part_path, expected).await {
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

                let conflict_policy = self.settings.read().await.conflict_policy;
                match finalize_part_file(
                    &record.part_path,
                    &record.dest_dir,
                    &record.filename,
                    conflict_policy,
                )
                .await
                {
                    Ok(final_path) => {
                        let total = metrics.downloaded.load(Ordering::Relaxed);
                        // Zero-history policy: delete from SQLite and active map immediately!
                        let _ = self.db.delete_download(id);
                        self.entries.lock().await.remove(&id);

                        info!("Completed download {} -> {}", record.filename, final_path.display());
                        self.emit_event(DaemonEvent::DownloadCompleted {
                            id,
                            filename: record.filename.clone(),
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
    ) {
        let id = record.id;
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
        let options = record.media_options.clone().unwrap_or_else(MediaOptions::default);
        let mut cancel_rx = metrics.cancel_tx.subscribe();
        metrics.active_chunks.store(1, Ordering::Relaxed);

        let res = ytdlp::download_media_to_partial_dir(
            &record.url,
            &record.filename,
            &record.part_path,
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
            let _ = tokio::fs::remove_dir_all(&record.part_path).await;
            return;
        }

        if metrics.cancel_flag.load(Ordering::SeqCst) {
            let dl = metrics.downloaded.load(Ordering::Relaxed);
            let _ = self
                .db
                .update_download_progress(id, dl, DownloadStatus::Paused, None);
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
                match finalize_part_file(
                    &output.main_file,
                    &record.dest_dir,
                    &final_name,
                    conflict_policy,
                )
                .await
                {
                    Ok(final_path) => {
                        // Also move any sidecar subtitle files (.srt/.vtt) right beside the video
                        for sidecar in &output.sidecar_files {
                            if let Some(sname) = sidecar.file_name().and_then(|n| n.to_str()) {
                                let _ = finalize_part_file(
                                    sidecar,
                                    &record.dest_dir,
                                    sname,
                                    conflict_policy,
                                )
                                .await;
                            }
                        }
                        let _ = tokio::fs::remove_dir_all(&record.part_path).await;
                        let total = metrics.downloaded.load(Ordering::Relaxed);
                        let _ = self.db.delete_download(id);
                        self.entries.lock().await.remove(&id);

                        info!(
                            "Completed media download {} -> {}",
                            final_name,
                            final_path.display()
                        );
                        self.emit_event(DaemonEvent::DownloadCompleted {
                            id,
                            filename: final_name,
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
            Ok(None) => {
                let dl = metrics.downloaded.load(Ordering::Relaxed);
                let _ = self
                    .db
                    .update_download_progress(id, dl, DownloadStatus::Paused, None);
            }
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

    async fn mark_error(&self, id: Uuid, status: DownloadStatus, msg: String) {
        let mut entries = self.entries.lock().await;
        if let Some(e) = entries.get_mut(&id) {
            e.record.status = status;
            e.record.error_message = Some(msg.clone());
            let dl = e.metrics.downloaded.load(Ordering::Relaxed);
            let _ = self
                .db
                .update_download_progress(id, dl, status, Some(&msg));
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

        // Open and pre-allocate .part file
        let file = OpenOptions::new()
            .create(true)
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
        metrics.downloaded.store(already_downloaded, Ordering::Relaxed);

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
                        &client,
                        &db,
                        &limiter,
                        &file,
                        &metrics,
                        &rec,
                        &chunk,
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
        {
            let guard = pool.lock().await;
            let snapshot: Vec<ChunkState> = guard.iter().map(|c| c.to_state()).collect();
            let _ = self.db.save_chunks(record.id, &snapshot);
        }

        if let Some(err) = first_err {
            return Err(err);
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
                    if attempt < MAX_RETRY_ATTEMPTS && !metrics.cancel_flag.load(Ordering::SeqCst) =>
                {
                    let delay = RETRY_BACKOFF_SECS[attempt.min(RETRY_BACKOFF_SECS.len() - 1)];
                    attempt += 1;
                    warn!(
                        "Transient stream error for {} (retry {}/{} in {}s): {}",
                        record.filename, attempt, MAX_RETRY_ATTEMPTS, delay, msg
                    );
                    tokio::time::sleep(Duration::from_secs(delay)).await;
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

        let existing_len = std::fs::metadata(&record.part_path)
            .map(|m| m.len())
            .unwrap_or(0);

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

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(offset == 0)
            .open(&record.part_path)
            .map_err(|e| DownloadFailure::Other(format!("Cannot open part file: {e}")))?;

        metrics.downloaded.store(offset, Ordering::Relaxed);
        metrics.active_chunks.store(1, Ordering::Relaxed);

        let mut stream = resp.bytes_stream();
        let mut cancel_rx = metrics.cancel_tx.subscribe();
        let mut last_db_flush = Instant::now();

        loop {
            let next_chunk = tokio::select! {
                _ = cancel_rx.changed() => {
                    if metrics.cancel_flag.load(Ordering::SeqCst) {
                        let _ = self.db.update_download_progress(
                            record.id,
                            offset,
                            DownloadStatus::Paused,
                            None,
                        );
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

    let resp = req
        .send()
        .await
        .map_err(|e| DownloadFailure::Transient(format!("Chunk {} request failed: {e}", chunk.chunk_index)))?;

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
    if status != StatusCode::PARTIAL_CONTENT && !status.is_success() {
        return Err(DownloadFailure::Other(format!(
            "Chunk {} returned HTTP {}",
            chunk.chunk_index,
            status.as_u16()
        )));
    }

    let mut stream = resp.bytes_stream();
    let mut cancel_rx = metrics.cancel_tx.subscribe();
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

    if chunk.current_byte.load(Ordering::Relaxed) > chunk.end_byte.load(Ordering::Relaxed) {
        chunk.done.store(true, Ordering::Relaxed);
    }
    let _ = db.update_chunk(record.id, &chunk.to_state());
    Ok(())
}

/// Verifies a downloaded file against an expected SHA256 or MD5 checksum.
/// Accepts `"sha256:<hex>"`, `"md5:<hex>"`, or raw 64-char (SHA256) / 32-char (MD5) hex strings.
async fn verify_file_checksum(path: &Path, expected_raw: &str) -> Result<()> {
    let trimmed = expected_raw.trim().to_ascii_lowercase();
    let (tool, expected_hex) = if let Some(rest) = trimmed.strip_prefix("sha256:") {
        ("sha256sum", rest.trim())
    } else if let Some(rest) = trimmed.strip_prefix("md5:") {
        ("md5sum", rest.trim())
    } else if trimmed.len() == 64 {
        ("sha256sum", trimmed.as_str())
    } else if trimmed.len() == 32 {
        ("md5sum", trimmed.as_str())
    } else {
        return Err(anyhow!(
            "Formato checksum non valido (usa 64 caratteri hex per SHA256 o 32 per MD5)"
        ));
    };

    let output = tokio::process::Command::new(tool)
        .arg(path)
        .output()
        .await
        .with_context(|| format!("Failed to run {tool}"))?;

    if !output.status.success() {
        return Err(anyhow!("{tool} failed to compute checksum"));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let actual_hex = stdout
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();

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

pub fn extract_filename(headers: &reqwest::header::HeaderMap, final_url: &str) -> String {
    if let Some(cd) = headers
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
    {
        // Try RFC 5987 filename*=UTF-8''...
        if let Some(idx) = cd.to_ascii_lowercase().find("filename*=") {
            let rest = &cd[idx + 10..];
            let part = rest.split(';').next().unwrap_or("").trim().trim_matches('"');
            if let Some((_, encoded)) = part.split_once("''") {
                if let Ok(decoded) = percent_decode(encoded) {
                    if !decoded.trim().is_empty() {
                        return sanitize_filename(&decoded);
                    }
                }
            }
        }
        // Try standard filename="..."
        if let Some(idx) = cd.to_ascii_lowercase().find("filename=") {
            let rest = &cd[idx + 9..];
            let name = rest.split(';').next().unwrap_or("").trim().trim_matches('"');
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
    if let Ok(parsed) = Url::parse(raw_url) {
        if let Some(seg) = parsed.path_segments().and_then(|s| s.last()) {
            return is_dynamic_script_name(seg);
        }
    }
    false
}

pub fn filename_from_url(raw_url: &str) -> String {
    if let Ok(parsed) = Url::parse(raw_url) {
        // First check if the path segment itself is a real filename (not a dynamic script)
        if let Some(seg) = parsed.path_segments().and_then(|s| s.last()) {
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
        if let Some(seg) = parsed.path_segments().and_then(|s| s.last()) {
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
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}
