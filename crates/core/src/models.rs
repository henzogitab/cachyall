use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use uuid::Uuid;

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

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    #[default]
    Auto,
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
        }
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
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "queued" => Self::Queued,
            "probing" => Self::Probing,
            "downloading" => Self::Downloading,
            "paused" => Self::Paused,
            "finalizing" => Self::Finalizing,
            "completed" => Self::Completed,
            "link_expired" => Self::LinkExpired,
            _ => Self::Error,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DownloadHeaders {
    pub cookie: Option<String>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowserInterceptPayload {
    pub url: String,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    RetryErrors,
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
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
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
    },
    SettingsUpdated {
        settings: Settings,
    },
    PostQueueActionUpdated {
        action: PostQueueAction,
    },
    ShuttingDown,
}
