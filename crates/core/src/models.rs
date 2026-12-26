use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivacyMode {
    #[default]
    Off,
    /// A1: Mask names/URLs in UI and notifications during download; restore real filename on completion.
    Discreet,
    /// A2: Like Discreet, plus completed files stay anonymized (`ca_<id>.dat`) until unlocked by user.
    VaultNames,
    /// B: Full AES-256-GCM content + filename encryption (`ca_<id>.cachyvault`) with Master or per-file password.
    VaultEncrypted,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PrivacyConfig {
    pub mode: PrivacyMode,
    #[serde(default)]
    pub master_salt: Option<String>,
    #[serde(default)]
    pub master_verifier: Option<String>,
    /// PBKDF2-HMAC-SHA256 iteration count (None = legacy 200k; new masters use OWASP 600k).
    #[serde(default)]
    pub pbkdf2_iterations: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultRecord {
    pub id: Uuid,
    pub vault_path: PathBuf,
    pub dest_dir: PathBuf,
    pub size_bytes: u64,
    pub content_encrypted: bool,
    pub uses_file_password: bool,
    pub salt_hex: Option<String>,
    pub nonce_hex: String,
    pub meta_cipher_hex: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultSnapshot {
    pub id: Uuid,
    pub vault_filename: String,
    pub dest_dir: PathBuf,
    pub size_bytes: u64,
    pub content_encrypted: bool,
    pub uses_file_password: bool,
    pub created_at: i64,
    #[serde(default)]
    pub decrypted_name: Option<String>,
    /// Not where it was left: moved by the user, or on a disk that is not connected.
    #[serde(default)]
    pub is_missing: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DebridProvider {
    #[default]
    None,
    RealDebrid,
    AllDebrid,
    Premiumize,
    DebridLink,
    TorBox,
    Offcloud,
    WorldDebrid,
    LinkSnappy,
    MegaDebrid,
    Deepbrid,
    Custom,
}

#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DebridConfig {
    pub provider: DebridProvider,
    pub api_key: String,
    /// Custom provider endpoint URL (supports `{url}` and `{key}` placeholders)
    #[serde(default)]
    pub custom_endpoint: String,
    /// Custom HTTP method: "POST" or "GET"
    #[serde(default)]
    pub custom_method: String,
    /// Optional custom auth header (e.g. "Authorization: Bearer {key}")
    #[serde(default)]
    pub custom_auth_header: String,
    /// Dot-separated JSON field path for direct download URL (e.g. "data.link")
    #[serde(default)]
    pub custom_json_path: String,
}

impl std::fmt::Debug for DebridConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DebridConfig")
            .field("provider", &self.provider)
            .field(
                "api_key",
                &if self.api_key.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("custom_endpoint", &self.custom_endpoint)
            .field("custom_method", &self.custom_method)
            .field(
                "custom_auth_header",
                &if self.custom_auth_header.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("custom_json_path", &self.custom_json_path)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    /// `auto` was the language of the system.
    #[default]
    #[serde(alias = "auto")]
    En,
    It,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    #[default]
    Rename,
    Overwrite,
    Skip,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleConfig {
    pub enabled: bool,
    /// Active window start hour (0..23)
    pub start_hour: u8,
    /// Active window end hour (0..23)
    pub end_hour: u8,
    /// If true, pause downloads outside the active window; otherwise apply speed limit inside window
    pub pause_outside_window: bool,
}

impl Default for ScheduleConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            start_hour: 1,
            end_hour: 7,
            pause_outside_window: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemeMode {
    #[default]
    Dark,
    Light,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostQueueAction {
    #[default]
    None,
    Suspend,
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CategoryRule {
    pub name: String,
    pub extensions: Vec<String>,
    #[serde(default)]
    pub dest_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadKind {
    #[default]
    Http,
    Media,
}

impl DownloadKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Media => "media",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Self {
        match s {
            "media" => Self::Media,
            _ => Self::Http,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaMode {
    #[default]
    VideoAudio,
    VideoSubtitlesSeparate,
    VideoSubtitlesBurned,
    AudioOnly,
    SubtitlesOnly,
    /// Every image and video of a blog or gallery, with gallery-dl.
    Gallery,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaOptions {
    pub mode: MediaMode,
    /// None means best available resolution
    pub max_height: Option<u32>,
    /// Container/format: "mp4" | "mkv" | "webm" (Video) or "mp3" | "opus" | "m4a" | "flac" (AudioOnly)
    pub format: String,
    /// Subtitle language selector for yt-dlp --sub-langs (e.g. "it.*,en.*", "it.*", "en.*", "all")
    #[serde(default)]
    pub sub_lang: Option<String>,
    /// Embed metadata, chapters, and cover thumbnail
    #[serde(default = "default_true")]
    pub embed_metadata: bool,
    /// Remove sponsored segments via SponsorBlock (YouTube)
    #[serde(default)]
    pub sponsorblock_remove: bool,
    /// Optional time range clip (e.g. "01:30-03:45")
    #[serde(default)]
    pub clip_range: Option<String>,
    /// Prefix output filename with YYYY-MM-DD upload/release date for chronological sorting
    #[serde(default)]
    pub prefix_upload_date: bool,
    /// Gallery: leave out what a blog republished from others.
    #[serde(default)]
    pub originals_only: bool,
}

impl Default for MediaOptions {
    fn default() -> Self {
        Self {
            mode: MediaMode::VideoAudio,
            max_height: None,
            format: "mp4".into(),
            sub_lang: None,
            embed_metadata: true,
            sponsorblock_remove: false,
            clip_range: None,
            prefix_upload_date: false,
            originals_only: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FollowKind {
    /// Channel or playlist: each new entry is downloaded.
    Media,
    /// A file that gets replaced with newer versions.
    File,
}

/// A link checked periodically for something new.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Follow {
    pub id: Uuid,
    pub url: String,
    pub title: String,
    pub kind: FollowKind,
    pub interval_minutes: u32,
    pub dest_dir: PathBuf,
    pub media_options: Option<MediaOptions>,
    /// Start downloads right away; otherwise they are added on hold, waiting for the user.
    pub auto_download: bool,
    pub paused: bool,
    /// Milliseconds since the epoch.
    pub last_check: Option<i64>,
    pub last_error: Option<String>,
    pub created_at: i64,
}

impl Follow {
    pub fn is_gallery(&self) -> bool {
        self.media_options
            .as_ref()
            .is_some_and(|o| o.mode == MediaMode::Gallery)
    }

    pub fn minutes_since_check(&self) -> Option<i64> {
        let last = self.last_check?;
        Some((chrono::Utc::now().timestamp_millis() - last).max(0) / 60_000)
    }

    /// Milliseconds until the next check (0 = now), `None` if on hold.
    pub fn due_in(&self, now_ms: i64) -> Option<u64> {
        if self.paused {
            return None;
        }
        let Some(last) = self.last_check else {
            return Some(0);
        };
        let elapsed = now_ms - last;
        // A negative value means that the clock was moved back
        if elapsed < 0 {
            return Some(0);
        }
        // After a failure (no network, say) do not wait for the whole interval
        let minutes = match self.last_error {
            Some(_) => self.interval_minutes.min(30),
            None => self.interval_minutes,
        };
        // Checks woken by the system timer can come slightly early: they must not be skipped
        let left = i64::from(minutes) * 60_000 - elapsed;
        Some(if left <= 120_000 { 0 } else { left as u64 })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewFollow {
    pub url: String,
    pub interval_minutes: u32,
    pub dest_dir: PathBuf,
    pub media_options: Option<MediaOptions>,
    pub auto_download: bool,
}

/// Something the browser extension asks the interface to show.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuiAction {
    Follow { url: String },
    Grab(GrabRequest),
    Gallery { url: String },
}

/// Links chosen in a page of the browser.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct GrabRequest {
    pub urls: Vec<String>,
    #[serde(default)]
    pub referer: Option<String>,
    #[serde(default)]
    pub user_agent: Option<String>,
    /// Cookies of each site (`https://example.com`): a link only gets those of its own.
    #[serde(default)]
    pub cookies: HashMap<String, String>,
    /// Name for streams, whose addresses say nothing.
    #[serde(default)]
    pub page_title: Option<String>,
    /// The links are what the page plays: its title fits any video or audio.
    #[serde(default)]
    pub titled: bool,
    /// Text of the links, by address.
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

impl GrabRequest {
    pub fn headers_for(&self, url: &str) -> DownloadHeaders {
        let origin = url::Url::parse(url).map(|u| u.origin().ascii_serialization());
        DownloadHeaders {
            cookie: origin.ok().and_then(|o| self.cookies.get(&o).cloned()),
            referer: self.referer.clone(),
            user_agent: self.user_agent.clone(),
            ..Default::default()
        }
    }
}

impl std::fmt::Debug for GrabRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GrabRequest({} links)", self.urls.len())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaPlaylistEntry {
    pub url: String,
    pub title: String,
    pub duration_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaProbeResult {
    pub url: String,
    pub title: String,
    pub uploader: Option<String>,
    pub duration_secs: Option<u64>,
    pub is_playlist: bool,
    pub entries: Vec<MediaPlaylistEntry>,
    pub available_heights: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadStatus {
    Queued,
    Probing,
    Downloading,
    Paused,
    Finalizing,
    Completed,
    Error,
    LinkExpired,
    /// The encrypted folder it belongs to is locked: resumes by itself when it is opened again.
    WaitingVault,
    /// The disk or remote folder it goes to is not connected: resumes by itself.
    WaitingDisk,
    /// Not allowed on the current network: resumes by itself.
    WaitingNetwork,
}

impl DownloadStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Probing => "probing",
            Self::Downloading => "downloading",
            Self::Paused => "paused",
            Self::Finalizing => "finalizing",
            Self::Completed => "completed",
            Self::Error => "error",
            Self::LinkExpired => "link_expired",
            Self::WaitingVault => "waiting_vault",
            Self::WaitingDisk => "waiting_disk",
            Self::WaitingNetwork => "waiting_network",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Self {
        match s {
            "queued" => Self::Queued,
            "probing" => Self::Probing,
            "downloading" => Self::Downloading,
            "paused" => Self::Paused,
            "finalizing" => Self::Finalizing,
            "completed" => Self::Completed,
            "link_expired" => Self::LinkExpired,
            "waiting_vault" => Self::WaitingVault,
            "waiting_disk" => Self::WaitingDisk,
            "waiting_network" => Self::WaitingNetwork,
            _ => Self::Error,
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct DownloadHeaders {
    pub cookie: Option<String>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    /// What else the browser sent: `Origin`, or what the player of the site adds.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, String>,
}

impl DownloadHeaders {
    /// Keeps the valid headers, without those that each request sets by itself.
    pub fn set_extra(&mut self, headers: BTreeMap<String, String>) {
        const OWN: &[&str] = &[
            "accept-encoding",
            "connection",
            "cookie",
            "expect",
            "host",
            "keep-alive",
            "priority",
            "range",
            "referer",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "upgrade-insecure-requests",
            "user-agent",
            "x-client-data",
        ];
        const OWN_GROUPS: &[&str] = &["content-", "if-", "proxy-"];
        self.extra = headers
            .into_iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value))
            .filter(|(name, value)| {
                let is_own = OWN.contains(&name.as_str())
                    || OWN_GROUPS.iter().any(|group| name.starts_with(group));
                !is_own
                    && reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_ok()
                    && value.bytes().all(|b| (b' '..=b'~').contains(&b))
            })
            .take(40)
            .collect();
    }
}

impl std::fmt::Debug for DownloadHeaders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DownloadHeaders")
            .field("cookie", &self.cookie.as_ref().map(|_| "[REDACTED]"))
            .field("referer", &self.referer)
            .field("user_agent", &self.user_agent)
            .field("extra", &self.extra.keys())
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkState {
    pub chunk_index: u32,
    pub start_byte: u64,
    pub current_byte: u64,
    pub end_byte: u64,
    pub done: bool,
}

impl ChunkState {
    pub fn downloaded(&self) -> u64 {
        self.current_byte.saturating_sub(self.start_byte)
    }

    pub fn remaining(&self) -> u64 {
        if self.done || self.current_byte > self.end_byte {
            0
        } else {
            (self.end_byte - self.current_byte) + 1
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadRecord {
    pub id: Uuid,
    #[serde(default)]
    pub kind: DownloadKind,
    #[serde(default)]
    pub media_options: Option<MediaOptions>,
    pub url: String,
    pub filename: String,
    pub dest_dir: PathBuf,
    pub part_path: PathBuf,
    pub headers: DownloadHeaders,
    pub total_size: Option<u64>,
    pub downloaded_bytes: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub supports_ranges: bool,
    pub status: DownloadStatus,
    pub error_message: Option<String>,
    pub created_at: i64,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub expected_checksum: Option<String>,
    /// True if the user asked for a dedicated Vault password. Only this flag is persisted:
    /// the password itself lives in RAM and must be re-entered after a daemon restart.
    #[serde(default)]
    pub requires_file_password: bool,
    /// Mount that must be present when the file is moved to `dest_dir`.
    #[serde(default)]
    pub dest_mount: Option<PathBuf>,
    /// Encrypted mount that holds `part_path`, if any.
    #[serde(default)]
    pub vault_mount: Option<PathBuf>,
    /// Address next to which a checksum may be published.
    #[serde(default)]
    pub checksum_url: Option<String>,
    /// Other servers with the same file. Used only if there is a checksum to verify the result.
    #[serde(default)]
    pub mirrors: Vec<String>,
    /// `None`: the one of all the files, whatever it is when it ends.
    #[serde(default)]
    pub privacy: Option<PrivacyMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadSnapshot {
    pub id: Uuid,
    pub kind: DownloadKind,
    pub url: String,
    pub filename: String,
    pub dest_dir: PathBuf,
    pub total_size: Option<u64>,
    pub downloaded_bytes: u64,
    pub speed_bps: u64,
    pub eta_secs: Option<u64>,
    pub active_chunks: u32,
    pub supports_ranges: bool,
    pub status: DownloadStatus,
    pub error_message: Option<String>,
    #[serde(default)]
    pub priority: i32,
    /// The dedicated Vault password was lost (daemon restart) and must be re-entered.
    #[serde(default)]
    pub file_password_missing: bool,
    /// Encrypted mount this download is written to, if any.
    #[serde(default)]
    pub vault_mount: Option<PathBuf>,
    /// The file does not match its checksum: resuming downloads it again from scratch.
    #[serde(default)]
    pub checksum_failed: bool,
    /// Servers it is downloaded from.
    #[serde(default)]
    pub servers: u32,
    /// Files so far, for a gallery.
    #[serde(default)]
    pub files: Option<u32>,
    #[serde(default)]
    pub privacy: PrivacyMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeResult {
    pub url: String,
    pub final_url: String,
    pub filename: String,
    pub total_size: Option<u64>,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    /// Other servers with the same file, from a Metalink.
    #[serde(default)]
    pub mirrors: Vec<String>,
    /// Checksum declared by the Metalink.
    #[serde(default)]
    pub checksum: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowserInterceptPayload {
    pub url: String,
    /// Link before redirects.
    #[serde(default)]
    pub original_url: Option<String>,
    pub filename: Option<String>,
    #[serde(default)]
    pub total_bytes: Option<u64>,
    #[serde(default)]
    pub is_media: bool,
    #[serde(default)]
    pub page_title: Option<String>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub cookie: Option<String>,
    /// Other headers the browser sent for this address.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// What the page plays, used if nothing can be downloaded from the page itself.
    #[serde(default)]
    pub fallback: Option<Box<BrowserInterceptPayload>>,
}

impl BrowserInterceptPayload {
    pub fn download_headers(&self) -> DownloadHeaders {
        let mut headers = DownloadHeaders {
            cookie: self.cookie.clone(),
            referer: self.referer.clone(),
            user_agent: self.user_agent.clone(),
            ..Default::default()
        };
        headers.set_extra(self.headers.clone());
        headers
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingConfirmation {
    pub request_id: Uuid,
    pub url: String,
    pub suggested_filename: String,
    pub dest_dir: PathBuf,
    pub headers: DownloadHeaders,
    pub probe: Option<ProbeResult>,
    #[serde(default)]
    pub is_media: bool,
    #[serde(default)]
    pub media_probe: Option<MediaProbeResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrabbedLink {
    pub id: Uuid,
    pub url: String,
    pub filename: String,
    pub is_media: bool,
    pub total_size: Option<u64>,
    pub duration_secs: Option<u64>,
    pub available_heights: Vec<u32>,
    pub headers: DownloadHeaders,
    pub probe: Option<ProbeResult>,
    pub selected: bool,
    #[serde(default)]
    pub playlist_title: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Settings {
    pub partials_dir: PathBuf,
    pub default_download_dir: PathBuf,
    pub max_concurrent: usize,
    pub connections_per_download: usize,
    pub speed_limit_bps: Option<u64>,
    #[serde(default)]
    pub categories: Vec<CategoryRule>,
    #[serde(default)]
    pub proxy_url: Option<String>,
    #[serde(default)]
    pub theme: ThemeMode,
    #[serde(default)]
    pub language: Language,
    #[serde(default)]
    pub conflict_policy: ConflictPolicy,
    #[serde(default)]
    pub ytdlp_cookies_browser: Option<String>,
    #[serde(default)]
    pub schedule: ScheduleConfig,
    #[serde(default)]
    pub debrid: DebridConfig,
    #[serde(default)]
    pub privacy: PrivacyConfig,
    /// Lock the Vault session after this many minutes without using it (0 = never).
    #[serde(default)]
    pub vault_auto_lock_minutes: u32,
    /// Sites with a privacy mode of their own.
    #[serde(default)]
    pub privacy_rules: Vec<crate::privacy::PrivacyRule>,
    /// Lock the Vault session when the desktop session is locked.
    #[serde(default)]
    pub vault_lock_with_screen: bool,
    /// Look for the checksum published next to a file and verify it.
    #[serde(default = "default_true")]
    pub auto_verify_checksum: bool,
    /// Download only through a VPN.
    #[serde(default)]
    pub vpn_only: bool,
    /// Interface to use as the VPN (`None` = detect it).
    #[serde(default)]
    pub vpn_interface: Option<String>,
    /// Wait while the connection is metered.
    #[serde(default)]
    pub pause_on_metered: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AddDownloadParams {
    pub url: String,
    pub filename: Option<String>,
    pub dest_dir: Option<PathBuf>,
    pub headers: DownloadHeaders,
    pub start_immediately: bool,
    pub probe: Option<ProbeResult>,
    pub confirmation_id: Option<Uuid>,
    #[serde(default)]
    pub kind: DownloadKind,
    #[serde(default)]
    pub media_options: Option<MediaOptions>,
    #[serde(default)]
    pub expected_checksum: Option<String>,
    #[serde(default)]
    pub file_password: Option<String>,
    /// `None`: the one of the site, or of all the files.
    #[serde(default)]
    pub privacy: Option<PrivacyMode>,
}

impl std::fmt::Debug for AddDownloadParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AddDownloadParams")
            .field("url", &self.url)
            .field("filename", &self.filename)
            .field("dest_dir", &self.dest_dir)
            .field("start_immediately", &self.start_immediately)
            .field("kind", &self.kind)
            .field(
                "file_password",
                &self.file_password.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum IpcRequest {
    Ping,
    Subscribe,
    GetState,
    ProbeUrl {
        url: String,
        headers: DownloadHeaders,
    },
    ProbeMedia {
        url: String,
        headers: DownloadHeaders,
    },
    GrabLinks {
        urls: Vec<String>,
        headers: DownloadHeaders,
    },
    InterceptFromBrowser {
        payload: BrowserInterceptPayload,
    },
    DismissConfirmation {
        request_id: Uuid,
    },
    AddDownload {
        params: AddDownloadParams,
    },
    Pause {
        id: Uuid,
    },
    Resume {
        id: Uuid,
    },
    Cancel {
        id: Uuid,
    },
    PauseAll,
    ResumeAll,
    /// Stop using an encrypted mount so that it can be locked normally.
    ReleaseVault {
        mount: PathBuf,
    },
    RetryErrors,
    /// Accept a file that does not match its checksum.
    KeepDespiteChecksum {
        id: Uuid,
    },
    SetFilePassword {
        id: Uuid,
        password: String,
    },
    UpdateLink {
        id: Uuid,
        new_url: String,
        headers: Option<DownloadHeaders>,
    },
    UpdateSettings {
        settings: Settings,
    },
    SetPriority {
        id: Uuid,
        delta: i32,
    },
    SetPostQueueAction {
        action: PostQueueAction,
    },
    TestDebrid {
        config: DebridConfig,
    },
    SetPrivacyMode {
        mode: PrivacyMode,
        passphrase: String,
        #[serde(default)]
        unlock_existing_vault: bool,
    },
    ChangeMasterPassphrase {
        current_passphrase: String,
        new_passphrase: String,
    },
    ResetMasterPassphrase {
        current_passphrase: String,
        #[serde(default)]
        unlock_existing_vault: bool,
    },
    UnlockPrivacySession {
        passphrase: String,
    },
    LockPrivacySession,
    ListFollows,
    AddFollow {
        follow: NewFollow,
    },
    UpdateFollow {
        id: Uuid,
        interval_minutes: u32,
        auto_download: bool,
        paused: bool,
    },
    RemoveFollow {
        id: Uuid,
    },
    CheckFollow {
        id: Uuid,
    },
    /// Replies with the address to open in a video player.
    Watch {
        id: Uuid,
    },
    OpenInGui {
        action: GuiAction,
    },
    /// Sent when the screen locks: honoured only if enabled, and only once downloads are over.
    ScreenLocked,
    /// Asks whether downloads can be saved in these folders, in the same order.
    CheckFolders {
        dirs: Vec<PathBuf>,
    },
    ListVault,
    UnlockVaultItem {
        id: Uuid,
        #[serde(default)]
        passphrase: Option<String>,
    },
    UnlockAllVault,
    DeleteVaultItem {
        id: Uuid,
    },
    /// Tells where a file of the Vault has been moved.
    LocateVaultItem {
        id: Uuid,
        file: PathBuf,
    },
    Shutdown,
}

impl std::fmt::Debug for IpcRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SetPrivacyMode {
                mode,
                unlock_existing_vault,
                ..
            } => f
                .debug_struct("SetPrivacyMode")
                .field("mode", mode)
                .field("passphrase", &"[REDACTED]")
                .field("unlock_existing_vault", unlock_existing_vault)
                .finish(),
            Self::ChangeMasterPassphrase { .. } => f
                .debug_struct("ChangeMasterPassphrase")
                .field("current_passphrase", &"[REDACTED]")
                .field("new_passphrase", &"[REDACTED]")
                .finish(),
            Self::ResetMasterPassphrase {
                unlock_existing_vault,
                ..
            } => f
                .debug_struct("ResetMasterPassphrase")
                .field("current_passphrase", &"[REDACTED]")
                .field("unlock_existing_vault", unlock_existing_vault)
                .finish(),
            Self::UnlockPrivacySession { .. } => f
                .debug_struct("UnlockPrivacySession")
                .field("passphrase", &"[REDACTED]")
                .finish(),
            Self::UnlockVaultItem { id, .. } => f
                .debug_struct("UnlockVaultItem")
                .field("id", id)
                .field("passphrase", &"[REDACTED]")
                .finish(),
            Self::TestDebrid { config } => f
                .debug_struct("TestDebrid")
                .field("config", config)
                .finish(),
            Self::AddDownload { params } => f
                .debug_struct("AddDownload")
                .field("params", params)
                .finish(),
            Self::Ping => write!(f, "Ping"),
            Self::Subscribe => write!(f, "Subscribe"),
            Self::GetState => write!(f, "GetState"),
            Self::ProbeUrl { url, .. } => write!(f, "ProbeUrl({url})"),
            Self::ProbeMedia { url, .. } => write!(f, "ProbeMedia({url})"),
            Self::GrabLinks { urls, .. } => write!(f, "GrabLinks(count={})", urls.len()),
            Self::InterceptFromBrowser { payload } => {
                write!(f, "InterceptFromBrowser({})", payload.url)
            }
            Self::DismissConfirmation { request_id } => {
                write!(f, "DismissConfirmation({request_id})")
            }
            Self::Pause { id } => write!(f, "Pause({id})"),
            Self::Resume { id } => write!(f, "Resume({id})"),
            Self::Cancel { id } => write!(f, "Cancel({id})"),
            Self::PauseAll => write!(f, "PauseAll"),
            Self::ReleaseVault { mount } => write!(f, "ReleaseVault({})", mount.display()),
            Self::ResumeAll => write!(f, "ResumeAll"),
            Self::RetryErrors => write!(f, "RetryErrors"),
            Self::KeepDespiteChecksum { id } => write!(f, "KeepDespiteChecksum({id})"),
            Self::SetFilePassword { id, .. } => write!(f, "SetFilePassword({id}, [REDACTED])"),
            Self::UpdateLink { id, .. } => write!(f, "UpdateLink({id})"),
            Self::UpdateSettings { .. } => write!(f, "UpdateSettings(..)"),
            Self::SetPriority { id, delta } => write!(f, "SetPriority({id}, {delta})"),
            Self::SetPostQueueAction { action } => write!(f, "SetPostQueueAction({action:?})"),
            Self::LockPrivacySession => write!(f, "LockPrivacySession"),
            Self::ListFollows => write!(f, "ListFollows"),
            Self::AddFollow { .. } => write!(f, "AddFollow(..)"),
            Self::UpdateFollow { id, .. } => write!(f, "UpdateFollow({id})"),
            Self::RemoveFollow { id } => write!(f, "RemoveFollow({id})"),
            Self::CheckFollow { id } => write!(f, "CheckFollow({id})"),
            Self::Watch { id } => write!(f, "Watch({id})"),
            Self::OpenInGui { .. } => write!(f, "OpenInGui(..)"),
            Self::CheckFolders { .. } => write!(f, "CheckFolders(..)"),
            Self::ScreenLocked => write!(f, "ScreenLocked"),
            Self::ListVault => write!(f, "ListVault"),
            Self::UnlockAllVault => write!(f, "UnlockAllVault"),
            Self::DeleteVaultItem { id } => write!(f, "DeleteVaultItem({id})"),
            Self::LocateVaultItem { id, .. } => write!(f, "LocateVaultItem({id})"),
            Self::Shutdown => write!(f, "Shutdown"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum IpcResponse {
    Ok {
        message: Option<String>,
    },
    Error {
        message: String,
    },
    State {
        downloads: Vec<DownloadSnapshot>,
        settings: Settings,
        pending_confirmations: Vec<PendingConfirmation>,
        #[serde(default)]
        post_queue_action: PostQueueAction,
        #[serde(default)]
        privacy_unlocked: bool,
        #[serde(default)]
        vault_items: Vec<VaultSnapshot>,
    },
    VaultList {
        items: Vec<VaultSnapshot>,
        privacy_unlocked: bool,
    },
    Probe {
        result: ProbeResult,
    },
    MediaProbe {
        result: MediaProbeResult,
    },
    Grabbed {
        items: Vec<GrabbedLink>,
    },
    Added {
        id: Uuid,
    },
    Follows {
        items: Vec<Follow>,
    },
    Folders {
        states: Vec<crate::folders::FolderState>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum DaemonEvent {
    Snapshot {
        downloads: Vec<DownloadSnapshot>,
        total_speed_bps: u64,
    },
    ConfirmRequested {
        confirmation: PendingConfirmation,
    },
    DownloadCompleted {
        id: Uuid,
        filename: String,
        dest_path: PathBuf,
        total_bytes: u64,
        #[serde(default)]
        checksum_verified: Option<bool>,
        /// Its name must not be shown.
        #[serde(default)]
        private: bool,
    },
    SettingsUpdated {
        settings: Settings,
    },
    PostQueueActionUpdated {
        action: PostQueueAction,
    },
    VaultUpdated {
        items: Vec<VaultSnapshot>,
        privacy_unlocked: bool,
    },
    FollowsUpdated {
        items: Vec<Follow>,
    },
    /// New contents found in a followed link.
    FollowNews {
        source: String,
        titles: Vec<String>,
        started: bool,
        #[serde(default)]
        private: bool,
    },
    GuiActionRequested {
        action: GuiAction,
    },
    ShuttingDown,
}
