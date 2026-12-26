use crate::ipc_client::{run_event_stream, send_request};
use crate::tray::{CatchyAllTray, TrayCommand, spawn_kde_tray};
use catchyall_core::gallery;
use catchyall_core::i18n::{set_language, t};
use catchyall_core::tr;
use catchyall_core::{
    AddDownloadParams, AppPaths, ConflictPolicy, DaemonEvent, DebridConfig, DebridProvider,
    DownloadHeaders, DownloadKind, DownloadSnapshot, DownloadStatus, FolderState, Follow,
    FollowKind, GrabRequest, GrabbedLink, GuiAction, IpcRequest, IpcResponse, Language, MediaMode,
    MediaOptions, MediaProbeResult, NewFollow, PendingConfirmation, PostQueueAction, PrivacyConfig,
    PrivacyMode, ProbeResult, ScheduleConfig, Settings, ThemeMode, VaultSnapshot,
};
use iced::widget::{
    Space, button, checkbox, column, container, horizontal_rule, pick_list, progress_bar, row,
    scrollable, text, text_input,
};
use iced::{
    Alignment, Background, Border, Color, Element, Length, Size, Subscription, Task, Theme,
    clipboard, time, window,
};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::UnboundedReceiver;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Screen {
    Downloads,
    /// Links to add, and the downloads that wait for a confirmation.
    Links,
    Follows,
    Vault,
    UpdateLink,
    Settings,
}

impl Screen {
    /// Screens that are done with once their action is completed: closing them goes back.
    fn is_temporary(self) -> bool {
        matches!(self, Self::UpdateLink | Self::Settings)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsTab {
    Folders,
    Network,
    Debrid,
    Privacy,
    Appearance,
    Mcp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivacyChoice {
    Off,
    Discreet,
    VaultNames,
    VaultEncrypted,
}

impl PrivacyChoice {
    fn from_core(m: PrivacyMode) -> Self {
        match m {
            PrivacyMode::Off => Self::Off,
            PrivacyMode::Discreet => Self::Discreet,
            PrivacyMode::VaultNames => Self::VaultNames,
            PrivacyMode::VaultEncrypted => Self::VaultEncrypted,
        }
    }

    fn to_core(self) -> PrivacyMode {
        match self {
            Self::Off => PrivacyMode::Off,
            Self::Discreet => PrivacyMode::Discreet,
            Self::VaultNames => PrivacyMode::VaultNames,
            Self::VaultEncrypted => PrivacyMode::VaultEncrypted,
        }
    }
}

impl std::fmt::Display for PrivacyChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Off => write!(f, "{}", t("Off (normal)", "Disattivata (normale)")),
            Self::Discreet => write!(
                f,
                "{}",
                t(
                    "A1 — Discreet (hides names in the UI and notifications, restores them when finished)",
                    "A1 — Discreto (maschera UI/notifiche, ripristina al termine)"
                )
            ),
            Self::VaultNames => write!(
                f,
                "{}",
                t(
                    "A2 — Name Vault (anonymous ca_*.dat files until unlocked)",
                    "A2 — Vault Nomi (file anonimi ca_*.dat fino a sblocco)"
                )
            ),
            Self::VaultEncrypted => {
                write!(
                    f,
                    "{}",
                    t(
                        "B — Total Privacy (AES-256-GCM encryption, .cachyvault)",
                        "B — Total Privacy (cifratura AES-256-GCM .cachyvault)"
                    )
                )
            }
        }
    }
}

const LINKS_INPUT_ID: &str = "links";

const PRIVACY_CHOICES: &[PrivacyChoice] = &[
    PrivacyChoice::Off,
    PrivacyChoice::Discreet,
    PrivacyChoice::VaultNames,
    PrivacyChoice::VaultEncrypted,
];

/// The privacy of one site or one download, in few words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilePrivacy(PrivacyMode);

const FILE_PRIVACY: &[FilePrivacy] = &[
    FilePrivacy(PrivacyMode::Off),
    FilePrivacy(PrivacyMode::Discreet),
    FilePrivacy(PrivacyMode::VaultNames),
    FilePrivacy(PrivacyMode::VaultEncrypted),
];

impl std::fmt::Display for FilePrivacy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.0 {
            PrivacyMode::Off => t("In clear", "In chiaro"),
            PrivacyMode::Discreet => t(
                "Hidden while downloading (A1)",
                "Nascosto mentre scarica (A1)",
            ),
            PrivacyMode::VaultNames => t("Vault, hidden name (A2)", "Vault, nome nascosto (A2)"),
            PrivacyMode::VaultEncrypted => t("Vault, encrypted (B)", "Vault, cifrato (B)"),
        })
    }
}

/// Minutes without using the Vault before the session locks itself (0 = never).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoLockPreset(u32);

impl std::fmt::Display for AutoLockPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            0 => write!(f, "{}", t("Never", "Mai")),
            m => write!(f, "{m} min"),
        }
    }
}

const AUTO_LOCK_PRESETS: &[AutoLockPreset] = &[
    AutoLockPreset(0),
    AutoLockPreset(5),
    AutoLockPreset(15),
    AutoLockPreset(30),
    AutoLockPreset(60),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpeedPreset {
    pub label: &'static str,
    pub bps: Option<u64>,
}

impl std::fmt::Display for SpeedPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.bps {
            Some(_) => write!(f, "{}", self.label),
            None => write!(f, "{}", t("Unlimited", "Illimitato")),
        }
    }
}

const SPEED_PRESETS: &[SpeedPreset] = &[
    SpeedPreset {
        label: "",
        bps: None,
    },
    SpeedPreset {
        label: "1 MB/s",
        bps: Some(1_000_000),
    },
    SpeedPreset {
        label: "2 MB/s",
        bps: Some(2_000_000),
    },
    SpeedPreset {
        label: "5 MB/s",
        bps: Some(5_000_000),
    },
    SpeedPreset {
        label: "10 MB/s",
        bps: Some(10_000_000),
    },
    SpeedPreset {
        label: "25 MB/s",
        bps: Some(25_000_000),
    },
    SpeedPreset {
        label: "50 MB/s",
        bps: Some(50_000_000),
    },
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualityPreset {
    pub label: String,
    pub max_height: Option<u32>,
}

impl std::fmt::Display for QualityPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.max_height {
            Some(_) => write!(f, "{}", self.label),
            None => write!(f, "{}", t("Best available", "Migliore disponibile")),
        }
    }
}

fn best_quality_preset() -> QualityPreset {
    QualityPreset {
        label: String::new(),
        max_height: None,
    }
}

fn default_quality_presets() -> Vec<QualityPreset> {
    vec![
        best_quality_preset(),
        QualityPreset {
            label: "2160p (4K)".into(),
            max_height: Some(2160),
        },
        QualityPreset {
            label: "1440p (2K)".into(),
            max_height: Some(1440),
        },
        QualityPreset {
            label: "1080p (Full HD)".into(),
            max_height: Some(1080),
        },
        QualityPreset {
            label: "720p (HD)".into(),
            max_height: Some(720),
        },
        QualityPreset {
            label: "480p".into(),
            max_height: Some(480),
        },
        QualityPreset {
            label: "360p".into(),
            max_height: Some(360),
        },
    ]
}

fn quality_presets_from_probe(probe: Option<&MediaProbeResult>) -> Vec<QualityPreset> {
    quality_presets(probe.map_or(&[], |p| p.available_heights.as_slice()))
}

fn quality_presets(heights: &[u32]) -> Vec<QualityPreset> {
    if heights.is_empty() {
        return default_quality_presets();
    }
    let mut list = vec![best_quality_preset()];
    for &h in heights {
        let label = match h {
            2160 => "2160p (4K)".into(),
            1440 => "1440p (2K)".into(),
            1080 => "1080p (Full HD)".into(),
            720 => "720p (HD)".into(),
            _ => format!("{h}p"),
        };
        list.push(QualityPreset {
            label,
            max_height: Some(h),
        });
    }
    list
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaModeChoice {
    VideoAudio,
    VideoSubtitlesSeparate,
    VideoSubtitlesBurned,
    AudioOnly,
    SubtitlesOnly,
    Gallery,
}

impl MediaModeChoice {
    fn has_subtitles(&self) -> bool {
        matches!(
            self,
            Self::VideoSubtitlesSeparate | Self::VideoSubtitlesBurned | Self::SubtitlesOnly
        )
    }

    fn is_video(&self) -> bool {
        matches!(
            self,
            Self::VideoAudio | Self::VideoSubtitlesSeparate | Self::VideoSubtitlesBurned
        )
    }

    fn needs_format(&self) -> bool {
        !matches!(self, Self::SubtitlesOnly | Self::Gallery)
    }

    fn to_core(self) -> MediaMode {
        match self {
            Self::VideoAudio => MediaMode::VideoAudio,
            Self::VideoSubtitlesSeparate => MediaMode::VideoSubtitlesSeparate,
            Self::VideoSubtitlesBurned => MediaMode::VideoSubtitlesBurned,
            Self::AudioOnly => MediaMode::AudioOnly,
            Self::SubtitlesOnly => MediaMode::SubtitlesOnly,
            Self::Gallery => MediaMode::Gallery,
        }
    }
}

impl std::fmt::Display for MediaModeChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::VideoAudio => write!(f, "Video + Audio"),
            Self::VideoSubtitlesSeparate => write!(
                f,
                "{}",
                t(
                    "Video + Subtitles (.srt file)",
                    "Video + Sottotitoli (file .srt)"
                )
            ),
            Self::VideoSubtitlesBurned => write!(
                f,
                "{}",
                t(
                    "Video + Subtitles (burned in)",
                    "Video + Sottotitoli (stampati)"
                )
            ),
            Self::AudioOnly => write!(f, "{}", t("Audio only", "Solo Audio")),
            Self::SubtitlesOnly => write!(
                f,
                "{}",
                t("Subtitles only (.srt)", "Solo Sottotitoli (.srt)")
            ),
            Self::Gallery => write!(
                f,
                "{}",
                t("Blog or image gallery", "Blog o galleria di immagini")
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubLangPreset {
    pub value: &'static str,
}

impl std::fmt::Display for SubLangPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match self.value {
            "it.*,en.*" => "Sub: IT + EN",
            "it.*" => t("Sub: Italian", "Sub: Italiano"),
            "en.*" => t("Sub: English", "Sub: Inglese"),
            _ => t("Sub: All", "Sub: Tutte"),
        };
        write!(f, "{label}")
    }
}

const SUB_LANG_PRESETS: &[SubLangPreset] = &[
    SubLangPreset { value: "it.*,en.*" },
    SubLangPreset { value: "it.*" },
    SubLangPreset { value: "en.*" },
    SubLangPreset { value: "all" },
];

fn category_label(name: &str) -> &str {
    match name {
        "Archives" => t("Archives", "Archivi"),
        "Documents" => t("Documents", "Documenti"),
        "Images" => t("Images", "Immagini"),
        other => other,
    }
}

/// Where a whole blog or gallery makes sense too.
const MEDIA_MODES_AND_GALLERY: &[MediaModeChoice] = &[
    MediaModeChoice::VideoAudio,
    MediaModeChoice::VideoSubtitlesSeparate,
    MediaModeChoice::VideoSubtitlesBurned,
    MediaModeChoice::AudioOnly,
    MediaModeChoice::SubtitlesOnly,
    MediaModeChoice::Gallery,
];

const VIDEO_FORMATS: &[&str] = &["mp4", "mkv", "webm"];
const AUDIO_FORMATS: &[&str] = &["mp3", "opus", "m4a", "flac"];

/// Minutes between two checks of a followed link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntervalChoice(pub u32);

const INTERVALS: &[IntervalChoice] = &[
    IntervalChoice(15),
    IntervalChoice(30),
    IntervalChoice(60),
    IntervalChoice(180),
    IntervalChoice(360),
    IntervalChoice(720),
    IntervalChoice(1440),
];

impl std::fmt::Display for IntervalChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            1440 => write!(f, "24 h"),
            m if m % 60 == 0 => write!(f, "{} h", m / 60),
            m => write!(f, "{m} min"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostQueueChoice {
    None,
    Suspend,
    Shutdown,
}

impl PostQueueChoice {
    fn from_core(a: PostQueueAction) -> Self {
        match a {
            PostQueueAction::None => Self::None,
            PostQueueAction::Suspend => Self::Suspend,
            PostQueueAction::Shutdown => Self::Shutdown,
        }
    }

    fn to_core(self) -> PostQueueAction {
        match self {
            Self::None => PostQueueAction::None,
            Self::Suspend => PostQueueAction::Suspend,
            Self::Shutdown => PostQueueAction::Shutdown,
        }
    }
}

impl std::fmt::Display for PostQueueChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "{}", t("Nothing", "Nulla")),
            Self::Suspend => write!(f, "{}", t("Suspend PC", "Sospendi PC")),
            Self::Shutdown => write!(f, "{}", t("Shut down PC", "Spegni PC")),
        }
    }
}

const POST_QUEUE_CHOICES: &[PostQueueChoice] = &[
    PostQueueChoice::None,
    PostQueueChoice::Suspend,
    PostQueueChoice::Shutdown,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThemeChoice {
    Dark,
    Light,
}

impl ThemeChoice {
    fn from_core(t: ThemeMode) -> Self {
        match t {
            ThemeMode::Dark => Self::Dark,
            ThemeMode::Light => Self::Light,
        }
    }

    fn to_core(self) -> ThemeMode {
        match self {
            Self::Dark => ThemeMode::Dark,
            Self::Light => ThemeMode::Light,
        }
    }
}

impl std::fmt::Display for ThemeChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dark => write!(f, "{}", t("Dark", "Scuro")),
            Self::Light => write!(f, "{}", t("Light", "Chiaro")),
        }
    }
}

const THEME_CHOICES: &[ThemeChoice] = &[ThemeChoice::Dark, ThemeChoice::Light];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LanguageChoice {
    En,
    It,
}

impl LanguageChoice {
    fn from_core(l: Language) -> Self {
        match l {
            Language::En => Self::En,
            Language::It => Self::It,
        }
    }

    fn to_core(self) -> Language {
        match self {
            Self::En => Language::En,
            Self::It => Language::It,
        }
    }
}

impl std::fmt::Display for LanguageChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::En => write!(f, "English"),
            Self::It => write!(f, "Italiano"),
        }
    }
}

const LANGUAGE_CHOICES: &[LanguageChoice] = &[LanguageChoice::En, LanguageChoice::It];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictChoice {
    Rename,
    Overwrite,
    Skip,
}

impl ConflictChoice {
    fn from_core(c: ConflictPolicy) -> Self {
        match c {
            ConflictPolicy::Rename => Self::Rename,
            ConflictPolicy::Overwrite => Self::Overwrite,
            ConflictPolicy::Skip => Self::Skip,
        }
    }

    fn to_core(self) -> ConflictPolicy {
        match self {
            Self::Rename => ConflictPolicy::Rename,
            Self::Overwrite => ConflictPolicy::Overwrite,
            Self::Skip => ConflictPolicy::Skip,
        }
    }
}

impl std::fmt::Display for ConflictChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rename => write!(f, "{}", t("Rename (1)", "Rinomina (1)")),
            Self::Overwrite => write!(f, "{}", t("Overwrite", "Sovrascrivi")),
            Self::Skip => write!(f, "{}", t("Skip", "Salta")),
        }
    }
}

const CONFLICT_CHOICES: &[ConflictChoice] = &[
    ConflictChoice::Rename,
    ConflictChoice::Overwrite,
    ConflictChoice::Skip,
];

const COOKIE_BROWSERS: &[&str] = &["None", "brave", "firefox", "chromium", "chrome", "vivaldi"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DebridChoice {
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

impl DebridChoice {
    fn from_core(p: DebridProvider) -> Self {
        match p {
            DebridProvider::None => Self::None,
            DebridProvider::RealDebrid => Self::RealDebrid,
            DebridProvider::AllDebrid => Self::AllDebrid,
            DebridProvider::Premiumize => Self::Premiumize,
            DebridProvider::DebridLink => Self::DebridLink,
            DebridProvider::TorBox => Self::TorBox,
            DebridProvider::Offcloud => Self::Offcloud,
            DebridProvider::WorldDebrid => Self::WorldDebrid,
            DebridProvider::LinkSnappy => Self::LinkSnappy,
            DebridProvider::MegaDebrid => Self::MegaDebrid,
            DebridProvider::Deepbrid => Self::Deepbrid,
            DebridProvider::Custom => Self::Custom,
        }
    }

    fn to_core(self) -> DebridProvider {
        match self {
            Self::None => DebridProvider::None,
            Self::RealDebrid => DebridProvider::RealDebrid,
            Self::AllDebrid => DebridProvider::AllDebrid,
            Self::Premiumize => DebridProvider::Premiumize,
            Self::DebridLink => DebridProvider::DebridLink,
            Self::TorBox => DebridProvider::TorBox,
            Self::Offcloud => DebridProvider::Offcloud,
            Self::WorldDebrid => DebridProvider::WorldDebrid,
            Self::LinkSnappy => DebridProvider::LinkSnappy,
            Self::MegaDebrid => DebridProvider::MegaDebrid,
            Self::Deepbrid => DebridProvider::Deepbrid,
            Self::Custom => DebridProvider::Custom,
        }
    }
}

impl std::fmt::Display for DebridChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "{}", t("None", "Nessuno")),
            Self::RealDebrid => write!(f, "Real-Debrid"),
            Self::AllDebrid => write!(f, "AllDebrid"),
            Self::Premiumize => write!(f, "Premiumize.me"),
            Self::DebridLink => write!(f, "Debrid-Link"),
            Self::TorBox => write!(f, "TorBox"),
            Self::Offcloud => write!(f, "Offcloud"),
            Self::WorldDebrid => write!(f, "World-Debrid"),
            Self::LinkSnappy => write!(f, "LinkSnappy"),
            Self::MegaDebrid => write!(f, "Mega-Debrid"),
            Self::Deepbrid => write!(f, "Deepbrid"),
            Self::Custom => write!(
                f,
                "{}",
                t("Custom (your own API)", "Custom (API personalizzata)")
            ),
        }
    }
}

const DEBRID_CHOICES: &[DebridChoice] = &[
    DebridChoice::None,
    DebridChoice::RealDebrid,
    DebridChoice::AllDebrid,
    DebridChoice::Premiumize,
    DebridChoice::DebridLink,
    DebridChoice::TorBox,
    DebridChoice::Offcloud,
    DebridChoice::WorldDebrid,
    DebridChoice::LinkSnappy,
    DebridChoice::MegaDebrid,
    DebridChoice::Deepbrid,
    DebridChoice::Custom,
];

const HTTP_METHODS: &[&str] = &["POST", "GET"];

#[derive(Debug, Clone)]
struct SessionCompleted {
    filename: String,
    dest_path: PathBuf,
    total_bytes: u64,
    checksum_verified: Option<bool>,
}

#[derive(Debug, Clone)]
struct ConfirmDraft {
    key: Uuid,
    /// Position among the links of a page, whose answers come in any order.
    order: Option<usize>,
    duration_secs: Option<u64>,
    request_id: Option<Uuid>,
    url: String,
    filename: String,
    dest_dir: String,
    checksum: String,
    headers: DownloadHeaders,
    probe: Option<ProbeResult>,
    is_media: bool,
    media_probe: Option<MediaProbeResult>,
    media_mode: MediaModeChoice,
    quality: QualityPreset,
    quality_options: Vec<QualityPreset>,
    format: String,
    sub_lang: SubLangPreset,
    embed_metadata: bool,
    sponsorblock_remove: bool,
    clip_range: String,
    prefix_upload_date: bool,
    originals_only: bool,
    file_password: String,
    /// Chosen by hand; otherwise it depends on the site.
    privacy: Option<PrivacyMode>,
}

impl ConfirmDraft {
    fn new(url: String, filename: String, dest_dir: String) -> Self {
        Self {
            key: Uuid::new_v4(),
            order: None,
            duration_secs: None,
            request_id: None,
            url,
            filename,
            dest_dir,
            checksum: String::new(),
            headers: DownloadHeaders::default(),
            probe: None,
            is_media: false,
            media_probe: None,
            media_mode: MediaModeChoice::VideoAudio,
            quality: best_quality_preset(),
            quality_options: default_quality_presets(),
            format: "mp4".into(),
            sub_lang: SUB_LANG_PRESETS[0],
            embed_metadata: true,
            sponsorblock_remove: false,
            clip_range: String::new(),
            prefix_upload_date: false,
            originals_only: false,
            file_password: String::new(),
            privacy: None,
        }
    }

    /// Addresses that decide its privacy.
    fn addresses(&self) -> impl Iterator<Item = &str> {
        let probe = self.probe.iter().flat_map(|p| [&p.url, &p.final_url]);
        std::iter::once(&self.url)
            .chain(&self.headers.referer)
            .chain(probe)
            .map(String::as_str)
    }

    fn privacy(&self, settings: &Settings) -> PrivacyMode {
        self.privacy
            .unwrap_or_else(|| settings.privacy_for(self.addresses()))
    }

    /// The site seen by the user: the one of the page, more than the one of the file.
    fn site(&self) -> Option<String> {
        let page = self.headers.referer.as_deref();
        page.and_then(catchyall_core::privacy::site_of)
            .or_else(|| catchyall_core::privacy::site_of(&self.url))
    }

    /// Is it among those shown with this filter?
    fn matches(&self, filter: &str) -> bool {
        let filter = filter.trim().to_lowercase();
        self.filename.to_lowercase().contains(&filter) || self.url.to_lowercase().contains(&filter)
    }

    fn has_quality(&self) -> bool {
        self.is_media && self.media_mode != MediaModeChoice::Gallery
    }

    fn set_media_mode(&mut self, mode: MediaModeChoice, settings: &Settings) {
        self.media_mode = mode;
        self.format = if mode.is_video() { "mp4" } else { "mp3" }.into();
        self.dest_dir = catchyall_core::config::suggest_dest_dir(
            &self.filename,
            true,
            Some(mode.to_core()),
            settings,
        )
        .to_string_lossy()
        .into_owned();
    }

    /// Extension of a video that is a plain file, if nothing has to be changed in it: then it is
    /// downloaded like any other file, with more connections, and can be watched meanwhile.
    fn plain_file(&self) -> Option<&'static str> {
        let ext = catchyall_core::watch::file_extension(self.probe.as_ref()?)?;
        let is_unchanged = self.is_media
            && self.media_mode == MediaModeChoice::VideoAudio
            && self.quality.max_height.is_none()
            && self.clip_range.trim().is_empty()
            && !self.sponsorblock_remove
            && !self.prefix_upload_date
            && (self.format == ext || !VIDEO_FORMATS.contains(&ext));
        is_unchanged.then_some(ext)
    }

    fn into_request(mut self, start_immediately: bool) -> IpcRequest {
        if let Some(ext) = self.plain_file() {
            self.is_media = false;
            let suffix = format!(".{ext}");
            if !self.filename.to_ascii_lowercase().ends_with(&suffix) {
                self.filename.push_str(&suffix);
            }
        }
        let (kind, media_options) = if self.is_media {
            (
                DownloadKind::Media,
                Some(MediaOptions {
                    mode: self.media_mode.to_core(),
                    max_height: self.quality.max_height,
                    format: self.format,
                    sub_lang: if self.media_mode.has_subtitles() {
                        Some(self.sub_lang.value.to_string())
                    } else {
                        None
                    },
                    embed_metadata: self.embed_metadata,
                    sponsorblock_remove: self.sponsorblock_remove,
                    clip_range: {
                        let r = self.clip_range.trim().to_string();
                        if r.is_empty() { None } else { Some(r) }
                    },
                    prefix_upload_date: self.prefix_upload_date,
                    originals_only: self.originals_only,
                }),
            )
        } else {
            (DownloadKind::Http, None)
        };
        let expected_checksum = if !self.is_media && !self.checksum.trim().is_empty() {
            Some(self.checksum.trim().to_string())
        } else {
            None
        };
        let params = AddDownloadParams {
            url: self.url,
            filename: Some(self.filename),
            dest_dir: Some(PathBuf::from(self.dest_dir)),
            headers: self.headers,
            start_immediately,
            probe: self.probe,
            confirmation_id: self.request_id,
            kind,
            media_options,
            expected_checksum,
            privacy: self.privacy,
            file_password: {
                if self.file_password.is_empty() {
                    None
                } else {
                    Some(self.file_password)
                }
            },
        };
        IpcRequest::AddDownload { params }
    }
}

impl From<PendingConfirmation> for ConfirmDraft {
    fn from(conf: PendingConfirmation) -> Self {
        let file_ext = conf
            .probe
            .as_ref()
            .filter(|_| conf.is_media)
            .and_then(catchyall_core::watch::file_extension);
        Self {
            format: file_ext
                .filter(|ext| VIDEO_FORMATS.contains(ext))
                .unwrap_or("mp4")
                .into(),
            request_id: Some(conf.request_id),
            headers: conf.headers,
            probe: conf.probe,
            is_media: conf.is_media,
            // A plain file has a single quality
            quality_options: if file_ext.is_some() {
                vec![best_quality_preset()]
            } else {
                quality_presets_from_probe(conf.media_probe.as_ref())
            },
            media_probe: conf.media_probe,
            ..Self::new(
                conf.url,
                conf.suggested_filename,
                conf.dest_dir.to_string_lossy().into_owned(),
            )
        }
    }
}

#[derive(Debug, Clone)]
struct UpdateLinkDraft {
    download_id: Uuid,
    filename: String,
    new_url: String,
}

fn is_tumblr(url: &str) -> bool {
    url.contains(".tumblr.com") || url.contains("/tumblr.com")
}

fn is_web_page(item: &GrabbedLink) -> bool {
    item.probe
        .as_ref()
        .and_then(|p| p.content_type.as_deref())
        .is_some_and(|t| t.starts_with("text/html"))
}

struct MediaMessages {
    modes: &'static [MediaModeChoice],
    mode: fn(MediaModeChoice) -> Message,
    quality: fn(QualityPreset) -> Message,
    format: fn(String) -> Message,
    sub_lang: fn(SubLangPreset) -> Message,
}

/// Row with what to download from a video: only the choices that apply are shown.
fn media_choices<'a>(
    mode: MediaModeChoice,
    quality: &QualityPreset,
    format: &str,
    sub_lang: SubLangPreset,
    on: MediaMessages,
) -> iced::widget::Row<'a, Message> {
    let mut bar = row![
        text("Media:").size(13),
        pick_list(on.modes, Some(mode), on.mode).padding([5, 8]),
    ]
    .spacing(8)
    .align_y(Alignment::Center);
    if mode.is_video() {
        bar = bar.push(
            pick_list(default_quality_presets(), Some(quality.clone()), on.quality).padding([5, 8]),
        );
    }
    if mode.needs_format() {
        let formats: Vec<String> = if mode.is_video() {
            VIDEO_FORMATS
        } else {
            AUDIO_FORMATS
        }
        .iter()
        .map(|s| s.to_string())
        .collect();
        bar = bar.push(pick_list(formats, Some(format.to_string()), on.format).padding([5, 8]));
    }
    if mode.has_subtitles() {
        bar = bar.push(pick_list(SUB_LANG_PRESETS, Some(sub_lang), on.sub_lang).padding([5, 8]));
    }
    bar
}

#[derive(Debug, Clone)]
pub enum FolderPickTarget {
    ConfirmDest,
    FollowDest,
    SettingsDefaultDest,
    SettingsPartials,
    SettingsCategory(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyfileTarget {
    MainPassphrase,
    ChangeCurrent,
    ChangeNew,
}

/// What to do with all the downloads to confirm, or with those shown by the filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkAction {
    Download,
    AddPaused,
    Cancel,
}

#[derive(Debug, Clone)]
pub enum ManualProbeOutcome {
    Http(ProbeResult),
    Media(MediaProbeResult),
}

pub type InitialStatePayload = (
    Vec<DownloadSnapshot>,
    Settings,
    Vec<PendingConfirmation>,
    PostQueueAction,
    bool,
    Vec<VaultSnapshot>,
);

#[derive(Debug, Clone)]
pub enum Message {
    // Initialization & IPC
    InitialStateLoaded(Result<InitialStatePayload, String>),
    DaemonEventReceived(DaemonEvent),
    TrayCommandReceived(TrayCommand),
    WindowCloseRequested(window::Id),
    WindowOpened(window::Id),
    IpcActionDone(Result<(), String>),

    // Navigation & Toolbar
    SelectTab(Screen),
    /// The address asked for, and what it leads to.
    ManualProbeCompleted(String, Result<ManualProbeOutcome, String>),
    PauseAll,
    ResumeAll,
    RetryErrors,
    SpeedPresetSelected(SpeedPreset),
    PostQueueChoiceSelected(PostQueueChoice),
    ToggleClipboardWatch,
    ClipboardTick,
    ClipboardRead(Option<String>),
    ToggleSettings,
    OpenPrivacySettings,
    QuitApp,

    // Confirmation dialog
    ConfirmFilenameChanged(String),
    ConfirmDestChanged(String),
    ConfirmChecksumChanged(String),
    ConfirmOriginalsToggled(bool),
    ConfirmMediaModeChanged(MediaModeChoice),
    ConfirmQualityChanged(QualityPreset),
    ConfirmFormatChanged(String),
    ConfirmSubLangChanged(SubLangPreset),
    ConfirmEmbedMetadataToggled(bool),
    ConfirmSponsorBlockToggled(bool),
    ConfirmClipRangeChanged(String),
    ConfirmPrefixDateToggled(bool),
    ConfirmFilePasswordChanged(String),
    ConfirmPrivacySelected(FilePrivacy),
    /// Keeps the choice for the whole site.
    ConfirmPrivacyForSite,
    /// Lists the videos of the open playlist one by one.
    ConfirmExpandPlaylist,
    BrowseFolder(FolderPickTarget),
    FolderPicked(FolderPickTarget, Option<PathBuf>),
    ConfirmSubmit {
        start_immediately: bool,
    },
    ConfirmCancel,
    ConfirmOpenQueued(Uuid),
    ConfirmStartQueued(Uuid),
    ConfirmCancelQueued(Uuid),
    ConfirmAll(BulkAction),
    ConfirmNumberedToggled(bool),
    ConfirmFilterChanged(String),
    /// Gives the choices of the open video to the others.
    ConfirmShareQuality,
    ConfirmShareFolder,
    FoldersChecked(HashMap<PathBuf, FolderState>),

    // Links to add
    LinksInputChanged(String),
    LinksImportTxt,
    LinksTxtPicked(Option<PathBuf>),
    LinksAnalyze,
    LinksAnalyzed {
        batch: u32,
        order: usize,
        result: Result<Vec<GrabbedLink>, String>,
    },
    LinksStop,

    // Followed links
    FollowUrlChanged(String),
    FollowIntervalChanged(IntervalChoice),
    FollowDestChanged(String),
    FollowMediaModeChanged(MediaModeChoice),
    FollowQualityChanged(QualityPreset),
    FollowFormatChanged(String),
    FollowSubLangChanged(SubLangPreset),
    FollowAutoToggled(bool),
    FollowOriginalsToggled(bool),
    /// Opens the screen with the link written here.
    FollowFromLinks,
    FollowSubmit,
    /// Gives up the link being filled in or added.
    FollowCancel,
    FollowAdded(Result<(), String>),
    FollowUpdate(Uuid, IntervalChoice, bool, bool),
    FollowCheck(Uuid),
    FollowRemove(Uuid),

    // Per-download actions
    PauseDownload(Uuid),
    ResumeDownload(Uuid),
    ReleaseVault(PathBuf),
    KeepDespiteChecksum(Uuid),
    Watch(Uuid),
    WatchOpened(Result<(), String>),
    AutoVerifyToggled(bool),
    VpnOnlyToggled(bool),
    VpnInterfaceSelected(String),
    PauseOnMeteredToggled(bool),
    CancelDownload(Uuid),
    CopyDownloadUrl(String),
    ChangePriority(Uuid, i32),
    OpenUpdateLinkModal(Uuid, String),
    UpdateLinkInputChanged(String),
    SubmitUpdateLink,
    CloseUpdateLinkModal,

    // Session-only completed list (RAM only)
    OpenFolder(PathBuf),
    ClearSessionCompleted,

    // Settings
    SelectSettingsTab(SettingsTab),
    CloseSettings,
    SettingsMaxConcurrentChanged(String),
    SettingsConnsChanged(String),
    SettingsPartialsChanged(String),
    SettingsDefaultDestChanged(String),
    SettingsCategoryDestChanged(usize, String),
    SettingsCategoryClear(usize),
    SettingsProxyChanged(String),
    SettingsThemeSelected(ThemeChoice),
    SettingsLanguageSelected(LanguageChoice),
    SettingsConflictSelected(ConflictChoice),
    SettingsCookiesBrowserSelected(String),
    SettingsScheduleEnabledToggled(bool),
    SettingsScheduleStartChanged(String),
    SettingsScheduleEndChanged(String),
    SettingsSchedulePauseOutsideToggled(bool),
    SettingsDebridProviderSelected(DebridChoice),
    SettingsDebridApiKeyChanged(String),
    SettingsDebridEndpointChanged(String),
    SettingsDebridMethodSelected(String),
    SettingsDebridAuthHeaderChanged(String),
    SettingsDebridJsonPathChanged(String),
    TestDebridConnection,
    DebridTestCompleted(Result<String, String>),
    CopyMcpConfig,
    SaveSettings,

    // Privacy & Vault
    PrivacyModeSelected(PrivacyChoice),
    PrivacyPassphraseChanged(String),
    PrivacyPassphraseConfirmChanged(String),
    PrivacyPickKeyfile(KeyfileTarget),
    PrivacyKeyfilePicked(KeyfileTarget, Option<PathBuf>),
    PrivacyApplyMode,
    PrivacyConfirmDisable {
        unlock_all: bool,
    },
    PrivacyCancelDisable,
    PrivacyToggleChangeMaster,
    PrivacyChangeCurrentChanged(String),
    PrivacyChangeNewChanged(String),
    PrivacyChangeConfirmChanged(String),
    PrivacySubmitChangeMaster,
    PrivacyRequestResetMaster,
    PrivacyConfirmResetMaster {
        unlock_all: bool,
    },
    PrivacyCancelResetMaster,
    PrivacyUnlockSession,
    PrivacyLockSession,
    PrivacySiteChanged(String),
    PrivacySiteModeSelected(FilePrivacy),
    PrivacySiteAdd,
    PrivacySiteRemove(String),
    VaultAutoLockSelected(AutoLockPreset),
    VaultLockWithScreenToggled(bool),
    PrivacyToggleReveal,
    VaultItemPasswordChanged(Uuid, String),
    DownloadPasswordSubmit(Uuid),
    VaultUnlockItem(Uuid),
    VaultUnlockAll,
    VaultDeleteItem(Uuid),
    /// Asks where a file of the Vault has been moved.
    VaultLocate(Uuid),
    VaultLocated(Uuid, Option<PathBuf>),
    VaultListed(Vec<VaultSnapshot>),
    PrivacyActionDone(Result<Option<String>, String>),
}

pub struct CatchyAllApp {
    paths: AppPaths,
    /// The only view shown in the central area.
    screen: Screen,
    /// Where to go when a temporary screen is closed.
    return_to: Screen,
    downloads: Vec<DownloadSnapshot>,
    session_completed: Vec<SessionCompleted>,
    total_speed_bps: u64,
    settings: Settings,
    post_queue_action: PostQueueAction,
    status_banner: Option<String>,
    window_id: Option<window::Id>,

    // Modals / views
    settings_tab: SettingsTab,
    settings_max_concurrent_input: String,
    settings_conns_input: String,
    settings_partials_input: String,
    settings_default_dest_input: String,
    settings_category_inputs: Vec<(String, String, String)>, // (name, exts_label, dest_dir)
    settings_proxy_input: String,
    settings_theme: ThemeChoice,
    settings_language: LanguageChoice,
    settings_conflict: ConflictChoice,
    settings_cookies_browser: String,
    settings_sched_enabled: bool,
    settings_sched_start: String,
    settings_sched_end: String,
    settings_sched_pause_outside: bool,
    settings_debrid_provider: DebridChoice,
    settings_debrid_api_key: String,
    settings_debrid_endpoint: String,
    settings_debrid_method: String,
    settings_debrid_auth_header: String,
    settings_debrid_json_path: String,
    debrid_test_status: Option<String>,
    has_ytdlp: bool,
    has_gallery_dl: bool,
    has_ffmpeg: bool,
    ytdlp_version_label: String,
    ffmpeg_version_label: String,

    // Privacy & Vault state
    vault_items: Vec<VaultSnapshot>,
    privacy_unlocked: bool,
    privacy_reveal_names: bool,
    settings_privacy_mode: PrivacyChoice,
    privacy_site_input: String,
    privacy_site_mode: FilePrivacy,
    privacy_passphrase_input: String,
    privacy_passphrase_confirm_input: String,
    privacy_pending_disable: bool,
    privacy_pending_reset: bool,
    privacy_show_change_master: bool,
    privacy_change_current_input: String,
    privacy_change_new_input: String,
    privacy_change_confirm_input: String,
    vault_item_passwords: HashMap<Uuid, String>,

    clipboard_watch: bool,
    last_clipboard_url: Option<String>,
    last_kde_progress_pct: Option<i32>,
    taskbar_progress: std::sync::mpsc::Sender<Option<i32>>,

    /// Single links being analysed.
    probing: usize,

    confirm_queue: VecDeque<ConfirmDraft>,
    confirm_filter: String,
    /// Puts 001, 002... before the names when they are added all together.
    confirm_numbered: bool,
    /// The folders shown now, and what the daemon says of them.
    checked_folders: Vec<PathBuf>,
    folder_states: HashMap<PathBuf, FolderState>,
    folders_checked_at: Instant,
    active_confirm: Option<ConfirmDraft>,
    update_link_draft: Option<UpdateLinkDraft>,

    // Links to add
    links_input: String,
    /// Links still to analyse, each with its position.
    links_queue: VecDeque<(usize, String, DownloadHeaders)>,
    links_running: usize,
    links_done: usize,
    links_total: usize,
    /// Links left out because they lead to web pages.
    links_pages: usize,
    /// Page of the browser that some of the links come from.
    links_pages_of_origin: Vec<(std::ops::Range<usize>, GrabRequest)>,
    /// Changes when the analysis is stopped: late answers are ignored.
    links_batch: u32,
    links_next_order: usize,

    // Followed links
    follows: Vec<Follow>,
    follow_url: String,
    follow_interval: IntervalChoice,
    follow_dest: String,
    follow_media_mode: MediaModeChoice,
    follow_quality: QualityPreset,
    follow_format: String,
    follow_sub_lang: SubLangPreset,
    follow_auto: bool,
    follow_originals: bool,
    follow_busy: bool,
    /// Stops the link being added.
    follow_adding: Option<iced::task::Handle>,

    // Channels & tray handle
    daemon_rx: Arc<tokio::sync::Mutex<Option<UnboundedReceiver<DaemonEvent>>>>,
    tray_rx: Arc<tokio::sync::Mutex<Option<UnboundedReceiver<TrayCommand>>>>,
    tray_handle: ksni::Handle<CatchyAllTray>,
    last_tray_tooltip: String,
}

impl CatchyAllApp {
    pub fn new(paths: AppPaths) -> (Self, Task<Message>) {
        let (daemon_tx, daemon_rx) = tokio::sync::mpsc::unbounded_channel();
        let (tray_tx, tray_rx) = tokio::sync::mpsc::unbounded_channel();

        let tray_handle = spawn_kde_tray(tray_tx);

        let sock_for_lock = paths.socket_path.clone();
        crate::desktop_bus::spawn_screen_lock_watcher(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                let _ = rt.block_on(send_request(&sock_for_lock, &IpcRequest::ScreenLocked));
            }
        });

        let sock_for_stream = paths.socket_path.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("event stream tokio runtime");
            rt.block_on(run_event_stream(sock_for_stream, daemon_tx));
        });

        let default_settings = Settings {
            partials_dir: paths.default_partials_dir.clone(),
            default_download_dir: paths.default_download_dir.clone(),
            max_concurrent: 3,
            connections_per_download: 6,
            speed_limit_bps: None,
            categories: paths.default_categories(),
            proxy_url: None,
            theme: ThemeMode::Dark,
            language: Language::En,
            conflict_policy: ConflictPolicy::Rename,
            ytdlp_cookies_browser: None,
            schedule: ScheduleConfig::default(),
            debrid: DebridConfig::default(),
            privacy: PrivacyConfig::default(),
            vault_auto_lock_minutes: 0,
            privacy_rules: Vec::new(),
            vault_lock_with_screen: false,
            auto_verify_checksum: true,
            vpn_only: false,
            vpn_interface: None,
            pause_on_metered: false,
        };

        let sock_for_init = paths.socket_path.clone();
        let init_task = Task::perform(
            async move {
                match send_request(&sock_for_init, &IpcRequest::GetState).await {
                    Ok(IpcResponse::State {
                        downloads,
                        settings,
                        pending_confirmations,
                        post_queue_action,
                        privacy_unlocked,
                        vault_items,
                    }) => Ok((
                        downloads,
                        settings,
                        pending_confirmations,
                        post_queue_action,
                        privacy_unlocked,
                        vault_items,
                    )),
                    Ok(IpcResponse::Error { message }) => Err(message),
                    Ok(_) => Err(t(
                        "Unexpected response from catchyalld",
                        "Risposta inattesa da catchyalld",
                    )
                    .into()),
                    Err(e) => Err(e.to_string()),
                }
            },
            Message::InitialStateLoaded,
        );

        let default_dest_str = default_settings
            .default_download_dir
            .to_string_lossy()
            .into_owned();

        let (open_id, open_task) = window::open(main_window_settings());
        let open_task = open_task.map(Message::WindowOpened);

        let ytdlp_ver = catchyall_core::ytdlp::ytdlp_version();
        let ffmpeg_ver = catchyall_core::ytdlp::ffmpeg_version();

        let app = Self {
            paths,
            screen: Screen::Downloads,
            return_to: Screen::Downloads,
            downloads: Vec::new(),
            session_completed: Vec::new(),
            total_speed_bps: 0,
            settings_max_concurrent_input: default_settings.max_concurrent.to_string(),
            settings_conns_input: default_settings.connections_per_download.to_string(),
            settings_partials_input: default_settings.partials_dir.to_string_lossy().into_owned(),
            settings_default_dest_input: default_dest_str.clone(),
            settings_category_inputs: default_settings
                .categories
                .iter()
                .map(|c| {
                    (
                        c.name.clone(),
                        c.extensions.join(", "),
                        c.dest_dir
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned())
                            .unwrap_or_default(),
                    )
                })
                .collect(),
            settings_proxy_input: String::new(),
            settings_theme: ThemeChoice::Dark,
            settings_language: LanguageChoice::En,
            settings_conflict: ConflictChoice::Rename,
            settings_cookies_browser: "None".into(),
            settings_sched_enabled: false,
            settings_sched_start: "1".into(),
            settings_sched_end: "7".into(),
            settings_sched_pause_outside: false,
            settings_debrid_provider: DebridChoice::None,
            settings_debrid_api_key: String::new(),
            settings_debrid_endpoint: String::new(),
            settings_debrid_method: "POST".into(),
            settings_debrid_auth_header: String::new(),
            settings_debrid_json_path: String::new(),
            debrid_test_status: None,
            has_ytdlp: ytdlp_ver.is_some(),
            has_gallery_dl: true,
            has_ffmpeg: ffmpeg_ver.is_some(),
            ytdlp_version_label: ytdlp_ver
                .unwrap_or_else(|| t("Not installed", "Non installato").into()),
            ffmpeg_version_label: ffmpeg_ver
                .unwrap_or_else(|| t("Not installed", "Non installato").into()),
            vault_items: Vec::new(),
            privacy_unlocked: false,
            privacy_reveal_names: false,
            settings_privacy_mode: PrivacyChoice::Off,
            privacy_site_input: String::new(),
            privacy_site_mode: FilePrivacy(PrivacyMode::VaultEncrypted),
            privacy_passphrase_input: String::new(),
            privacy_passphrase_confirm_input: String::new(),
            privacy_pending_disable: false,
            privacy_pending_reset: false,
            privacy_show_change_master: false,
            privacy_change_current_input: String::new(),
            privacy_change_new_input: String::new(),
            privacy_change_confirm_input: String::new(),
            vault_item_passwords: HashMap::new(),
            clipboard_watch: false,
            last_clipboard_url: None,
            last_kde_progress_pct: None,
            taskbar_progress: crate::desktop_bus::spawn_taskbar_progress(),
            settings: default_settings,
            post_queue_action: PostQueueAction::None,
            status_banner: None,
            window_id: Some(open_id),
            settings_tab: SettingsTab::Folders,
            probing: 0,
            confirm_queue: VecDeque::new(),
            confirm_filter: String::new(),
            confirm_numbered: false,
            checked_folders: vec![],
            folder_states: HashMap::new(),
            folders_checked_at: Instant::now(),
            active_confirm: None,
            update_link_draft: None,
            links_input: String::new(),
            links_queue: VecDeque::new(),
            links_running: 0,
            links_done: 0,
            links_total: 0,
            links_pages: 0,
            links_pages_of_origin: Vec::new(),
            links_batch: 0,
            links_next_order: 0,
            follows: Vec::new(),
            follow_url: String::new(),
            follow_interval: IntervalChoice(60),
            follow_dest: default_dest_str,
            follow_media_mode: MediaModeChoice::VideoAudio,
            follow_quality: best_quality_preset(),
            follow_format: "mp4".into(),
            follow_sub_lang: SUB_LANG_PRESETS[0],
            follow_auto: true,
            follow_originals: false,
            follow_busy: false,
            follow_adding: None,
            daemon_rx: Arc::new(tokio::sync::Mutex::new(Some(daemon_rx))),
            tray_rx: Arc::new(tokio::sync::Mutex::new(Some(tray_rx))),
            tray_handle,
            last_tray_tooltip: String::new(),
        };

        (app, Task::batch([init_task, open_task]))
    }

    pub fn title(&self, _id: window::Id) -> String {
        if self.total_speed_bps > 0 {
            format!("CatchyAll — {}/s", format_bytes(self.total_speed_bps))
        } else {
            "CatchyAll".into()
        }
    }

    pub fn theme(&self, _id: window::Id) -> Theme {
        match self.settings.theme {
            ThemeMode::Dark => Theme::Dark,
            ThemeMode::Light => Theme::Light,
        }
    }

    pub fn subscription(&self) -> Subscription<Message> {
        let daemon_rx = Arc::clone(&self.daemon_rx);
        let daemon_sub = Subscription::run_with_id("daemon-events", {
            iced::futures::stream::unfold(daemon_rx, |rx_holder| async move {
                let mut guard = rx_holder.lock().await;
                let rx = guard.as_mut()?;
                let ev = rx.recv().await?;
                drop(guard);
                Some((Message::DaemonEventReceived(ev), rx_holder))
            })
        });

        let tray_rx = Arc::clone(&self.tray_rx);
        let tray_sub = Subscription::run_with_id("kde-tray", {
            iced::futures::stream::unfold(tray_rx, |rx_holder| async move {
                let mut guard = rx_holder.lock().await;
                let rx = guard.as_mut()?;
                let cmd = rx.recv().await?;
                drop(guard);
                Some((Message::TrayCommandReceived(cmd), rx_holder))
            })
        });

        let close_sub = window::close_requests().map(Message::WindowCloseRequested);

        if self.clipboard_watch {
            let clip_sub = time::every(Duration::from_millis(1200)).map(|_| Message::ClipboardTick);
            Subscription::batch([daemon_sub, tray_sub, close_sub, clip_sub])
        } else {
            Subscription::batch([daemon_sub, tray_sub, close_sub])
        }
    }

    pub fn update(&mut self, message: Message) -> Task<Message> {
        let task = self.handle(message);
        Task::batch([task, self.check_visible_folders()])
    }

    /// The folders written in the current screen.
    fn visible_folders(&self) -> Vec<PathBuf> {
        let dirs: Vec<&str> = match self.screen {
            Screen::Links => self
                .active_confirm
                .iter()
                .chain(&self.confirm_queue)
                .map(|d| d.dest_dir.as_str())
                .collect(),
            Screen::Follows => vec![&self.follow_dest],
            Screen::Settings if self.settings_tab == SettingsTab::Folders => self
                .settings_category_inputs
                .iter()
                .map(|(_, _, dir)| dir.as_str())
                .chain([
                    self.settings_partials_input.as_str(),
                    self.settings_default_dest_input.as_str(),
                ])
                .collect(),
            _ => vec![],
        };
        let mut dirs: Vec<PathBuf> = dirs
            .into_iter()
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(PathBuf::from)
            .collect();
        dirs.sort();
        dirs.dedup();
        dirs
    }

    /// Asks the daemon about them when they change, and now and then if one cannot be used: the
    /// disk may have been connected in the meantime.
    fn check_visible_folders(&mut self) -> Task<Message> {
        let dirs = self.visible_folders();
        let is_stale = self
            .folder_states
            .values()
            .any(|s| !matches!(s, FolderState::Ready | FolderState::ToCreate))
            && self.folders_checked_at.elapsed() > Duration::from_secs(3);
        if dirs == self.checked_folders && !is_stale {
            return Task::none();
        }
        self.checked_folders.clone_from(&dirs);
        self.folders_checked_at = Instant::now();
        if dirs.is_empty() {
            self.folder_states.clear();
            return Task::none();
        }
        let sock = self.paths.socket_path.clone();
        Task::perform(
            async move {
                let req = IpcRequest::CheckFolders { dirs: dirs.clone() };
                match send_request(&sock, &req).await {
                    Ok(IpcResponse::Folders { states }) => dirs.into_iter().zip(states).collect(),
                    _ => HashMap::new(),
                }
            },
            Message::FoldersChecked,
        )
    }

    /// Says what will happen with a folder that is not ready.
    fn folder_note(&self, dir: &str) -> Option<Element<'_, Message>> {
        let dir = Path::new(dir.trim());
        let state = self.folder_states.get(dir)?;
        let (note, color) = match state.problem(dir) {
            Some(problem) => (format!("⚠ {problem}"), Color::from_rgb(1.0, 0.68, 0.45)),
            None if *state == FolderState::ToCreate => (
                t(
                    "This folder does not exist: it will be created",
                    "Questa cartella non esiste: verrà creata",
                )
                .into(),
                Color::from_rgb(0.65, 0.72, 0.8),
            ),
            None if *state == FolderState::VaultClosed => (
                t(
                    "The vault is closed: the download will wait until you open it",
                    "Il vault è chiuso: il download aspetterà finché non lo apri",
                )
                .into(),
                Color::from_rgb(0.95, 0.85, 0.5),
            ),
            None => return None,
        };
        Some(text(note).size(12).color(color).into())
    }

    fn handle(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::InitialStateLoaded(Ok((
                downloads,
                settings,
                pending,
                post_action,
                privacy_unlocked,
                vault_items,
            ))) => {
                self.downloads = downloads;
                self.apply_settings_to_inputs(&settings);
                self.follow_dest = settings.default_download_dir.to_string_lossy().into_owned();
                self.settings = settings;
                set_language(self.settings.language);
                self.post_queue_action = post_action;
                self.privacy_unlocked = privacy_unlocked;
                self.vault_items = vault_items;
                self.sync_tray_state();
                for conf in pending {
                    self.enqueue_confirmation(conf);
                }
                Task::none()
            }
            Message::InitialStateLoaded(Err(e)) => {
                self.status_banner = Some(tr!(
                    "Daemon connection error: {e}",
                    "Errore connessione daemon: {e}"
                ));
                Task::none()
            }
            Message::DaemonEventReceived(ev) => match ev {
                DaemonEvent::Snapshot {
                    downloads,
                    total_speed_bps,
                } => {
                    self.downloads = downloads;
                    self.total_speed_bps = total_speed_bps;
                    self.sync_tray_tooltip();
                    self.sync_kde_taskbar_progress();
                    Task::none()
                }
                DaemonEvent::ConfirmRequested { confirmation } => {
                    self.enqueue_confirmation(confirmation);
                    self.ensure_window_open()
                }
                DaemonEvent::DownloadCompleted {
                    id: _,
                    filename,
                    dest_path,
                    total_bytes,
                    checksum_verified,
                    private,
                } => {
                    self.session_completed.insert(
                        0,
                        SessionCompleted {
                            filename: filename.clone(),
                            dest_path: dest_path.clone(),
                            total_bytes,
                            checksum_verified,
                        },
                    );
                    let check_note = if checksum_verified == Some(true) {
                        " [Checksum OK]"
                    } else {
                        ""
                    };
                    let notif_body = if !private {
                        tr!(
                            "{} ({}){}\nSaved in {}",
                            "{} ({}){}\nSalvato in {}",
                            filename,
                            format_bytes(total_bytes),
                            check_note,
                            dest_path
                                .parent()
                                .map(|p| p.display().to_string())
                                .unwrap_or_default()
                        )
                    } else {
                        tr!(
                            "Protected download completed ({}){}",
                            "Download protetto completato ({}){}",
                            format_bytes(total_bytes),
                            check_note
                        )
                    };
                    let _ = notify_rust::Notification::new()
                        .summary(t(
                            "CatchyAll — Download completed",
                            "CatchyAll — Download completato",
                        ))
                        .body(&notif_body)
                        .icon("org.catchyall.CatchyAll")
                        .show();
                    Task::none()
                }
                DaemonEvent::SettingsUpdated { settings } => {
                    // Do not throw away what is being typed in the settings screen
                    if self.screen != Screen::Settings {
                        self.apply_settings_to_inputs(&settings);
                    }
                    self.settings = settings;
                    set_language(self.settings.language);
                    Task::none()
                }
                DaemonEvent::PostQueueActionUpdated { action } => {
                    self.post_queue_action = action;
                    Task::none()
                }
                DaemonEvent::VaultUpdated {
                    items,
                    privacy_unlocked,
                } => {
                    self.vault_items = items;
                    self.privacy_unlocked = privacy_unlocked;
                    if !self.can_reveal_names() {
                        self.privacy_reveal_names = false;
                    }
                    Task::none()
                }
                DaemonEvent::FollowsUpdated { items } => {
                    self.follows = items;
                    Task::none()
                }
                // Announced by the daemon, which may be running on its own
                DaemonEvent::FollowNews { .. } => Task::none(),
                DaemonEvent::GuiActionRequested { action } => {
                    self.status_banner = None;
                    let analyze = match action {
                        GuiAction::Follow { url } => {
                            self.set_follow_url(url);
                            self.go_to(Screen::Follows);
                            Task::none()
                        }
                        GuiAction::Gallery { url } => {
                            self.confirm_gallery(url);
                            Task::none()
                        }
                        GuiAction::Grab(grab) => {
                            if self.screen != Screen::Settings {
                                self.go_to(Screen::Links);
                            }
                            let links = grab
                                .urls
                                .iter()
                                .map(|u| (u.clone(), grab.headers_for(u)))
                                .collect();
                            self.analyze_links_with(links, Some(grab))
                        }
                    };
                    Task::batch([self.ensure_window_open(), analyze])
                }
                DaemonEvent::ShuttingDown => iced::exit(),
            },
            Message::TrayCommandReceived(cmd) => match cmd {
                TrayCommand::ToggleWindow => {
                    if let Some(id) = self.window_id.take() {
                        self.sync_tray_state();
                        window::close(id)
                    } else {
                        self.open_new_window()
                    }
                }
                TrayCommand::ToggleClipboard => {
                    self.clipboard_watch = !self.clipboard_watch;
                    self.last_clipboard_url = None;
                    let enabled = self.clipboard_watch;
                    self.tray_handle.update(move |tray| {
                        tray.clipboard_watch = enabled;
                    });
                    Task::none()
                }
                TrayCommand::PauseAll => self.send_ipc(IpcRequest::PauseAll),
                TrayCommand::ResumeAll => self.send_ipc(IpcRequest::ResumeAll),
                TrayCommand::Quit => self.quit_app(),
            },
            Message::WindowCloseRequested(id) => {
                if self.window_id == Some(id) {
                    self.window_id = None;
                }
                self.sync_tray_state();
                window::close(id)
            }
            Message::WindowOpened(id) => {
                self.window_id = Some(id);
                self.sync_tray_state();
                window::gain_focus(id)
            }
            Message::IpcActionDone(Ok(())) => {
                self.status_banner = None;
                Task::none()
            }
            Message::IpcActionDone(Err(e)) => {
                self.status_banner = Some(e);
                Task::none()
            }

            // Navigation & Toolbar
            Message::SelectTab(tab) => {
                self.status_banner = None;
                self.go_to(tab);
                if tab == Screen::Vault {
                    return self.refresh_vault();
                }
                if tab == Screen::Links {
                    return iced::widget::text_input::focus(LINKS_INPUT_ID);
                }
                Task::none()
            }
            Message::ManualProbeCompleted(raw_url, res) => {
                self.probing = self.probing.saturating_sub(1);
                match res {
                    Ok(ManualProbeOutcome::Http(p)) => {
                        let dest_dir = catchyall_core::config::suggest_dest_dir(
                            &p.filename,
                            false,
                            None,
                            &self.settings,
                        )
                        .to_string_lossy()
                        .into_owned();
                        self.confirm_now(ConfirmDraft {
                            probe: Some(p.clone()),
                            ..ConfirmDraft::new(p.final_url, p.filename, dest_dir)
                        });
                    }
                    Ok(ManualProbeOutcome::Media(m)) => {
                        let name = catchyall_core::engine::sanitize_filename(&m.title);
                        let dest_dir = catchyall_core::config::suggest_dest_dir(
                            &name,
                            true,
                            Some(MediaMode::VideoAudio),
                            &self.settings,
                        )
                        .to_string_lossy()
                        .into_owned();
                        let q_opts = quality_presets_from_probe(Some(&m));
                        self.confirm_now(ConfirmDraft {
                            is_media: true,
                            quality_options: q_opts,
                            media_probe: Some(m.clone()),
                            ..ConfirmDraft::new(m.url, name, dest_dir)
                        });
                    }
                    Err(e) => {
                        self.status_banner = Some(tr!("Analysis: {e}", "Analisi: {e}"));
                        let is_media = catchyall_core::ytdlp::is_media_url(&raw_url);
                        let name = catchyall_core::engine::filename_from_url(&raw_url);
                        let dest_dir = catchyall_core::config::suggest_dest_dir(
                            &name,
                            is_media,
                            if is_media {
                                Some(MediaMode::VideoAudio)
                            } else {
                                None
                            },
                            &self.settings,
                        )
                        .to_string_lossy()
                        .into_owned();
                        self.confirm_now(ConfirmDraft {
                            is_media,
                            ..ConfirmDraft::new(raw_url, name, dest_dir)
                        });
                    }
                }
                Task::none()
            }
            Message::PauseAll => self.send_ipc(IpcRequest::PauseAll),
            Message::ResumeAll => self.send_ipc(IpcRequest::ResumeAll),
            Message::RetryErrors => self.send_ipc(IpcRequest::RetryErrors),
            Message::SpeedPresetSelected(preset) => {
                let mut next = self.settings.clone();
                next.speed_limit_bps = preset.bps;
                self.settings = next.clone();
                self.send_ipc(IpcRequest::UpdateSettings { settings: next })
            }
            Message::PostQueueChoiceSelected(choice) => {
                let action = choice.to_core();
                self.post_queue_action = action;
                self.send_ipc(IpcRequest::SetPostQueueAction { action })
            }
            Message::ToggleClipboardWatch => {
                self.clipboard_watch = !self.clipboard_watch;
                self.last_clipboard_url = None;
                let enabled = self.clipboard_watch;
                self.tray_handle.update(move |tray| {
                    tray.clipboard_watch = enabled;
                });
                self.status_banner = if self.clipboard_watch {
                    Some(
                        t("Clipboard monitor ON: copied URLs are added to the links to confirm.", "Monitoraggio appunti ATTIVO: i link copiati si aggiungono a quelli da confermare.")
                            .into(),
                    )
                } else {
                    None
                };
                Task::none()
            }
            Message::ClipboardTick => clipboard::read().map(Message::ClipboardRead),
            Message::ClipboardRead(Some(raw)) => {
                let trimmed = raw.trim().to_string();
                if (trimmed.starts_with("http://") || trimmed.starts_with("https://"))
                    && !trimmed.contains(char::is_whitespace)
                    && self.last_clipboard_url.as_deref() != Some(trimmed.as_str())
                {
                    self.last_clipboard_url = Some(trimmed.clone());
                    self.status_banner = Some(tr!(
                        "Link caught from the clipboard: {}",
                        "Link catturato dagli appunti: {}",
                        truncate_url(&trimmed, 72)
                    ));
                    return self.analyze_links(vec![trimmed]);
                }
                Task::none()
            }
            Message::ClipboardRead(None) => Task::none(),
            Message::ToggleSettings => {
                if self.screen == Screen::Settings {
                    return self.update(Message::CloseSettings);
                }
                self.status_banner = None;
                self.apply_settings_to_inputs(&self.settings.clone());
                self.go_to(Screen::Settings);
                Task::none()
            }
            Message::OpenPrivacySettings => {
                self.settings_tab = SettingsTab::Privacy;
                self.apply_settings_to_inputs(&self.settings.clone());
                self.go_to(Screen::Settings);
                Task::none()
            }
            Message::QuitApp => self.quit_app(),

            // Confirmation dialog
            Message::ConfirmFilenameChanged(s) => {
                if let Some(d) = &mut self.active_confirm {
                    d.filename = s;
                }
                Task::none()
            }
            Message::ConfirmDestChanged(s) => {
                if let Some(d) = &mut self.active_confirm {
                    d.dest_dir = s;
                }
                Task::none()
            }
            Message::ConfirmOriginalsToggled(v) => {
                if let Some(d) = &mut self.active_confirm {
                    d.originals_only = v;
                }
                Task::none()
            }
            Message::ConfirmChecksumChanged(s) => {
                if let Some(d) = &mut self.active_confirm {
                    d.checksum = s;
                }
                Task::none()
            }
            Message::ConfirmMediaModeChanged(mode) => {
                if let Some(d) = &mut self.active_confirm {
                    d.set_media_mode(mode, &self.settings);
                }
                Task::none()
            }
            Message::ConfirmQualityChanged(q) => {
                if let Some(d) = &mut self.active_confirm {
                    d.quality = q;
                }
                Task::none()
            }
            Message::ConfirmFormatChanged(fmt) => {
                if let Some(d) = &mut self.active_confirm {
                    d.format = fmt;
                }
                Task::none()
            }
            Message::ConfirmSubLangChanged(lang) => {
                if let Some(d) = &mut self.active_confirm {
                    d.sub_lang = lang;
                }
                Task::none()
            }
            Message::ConfirmEmbedMetadataToggled(v) => {
                if let Some(d) = &mut self.active_confirm {
                    d.embed_metadata = v;
                }
                Task::none()
            }
            Message::ConfirmSponsorBlockToggled(v) => {
                if let Some(d) = &mut self.active_confirm {
                    d.sponsorblock_remove = v;
                }
                Task::none()
            }
            Message::ConfirmClipRangeChanged(s) => {
                if let Some(d) = &mut self.active_confirm {
                    d.clip_range = s;
                }
                Task::none()
            }
            Message::ConfirmPrefixDateToggled(v) => {
                if let Some(d) = &mut self.active_confirm {
                    d.prefix_upload_date = v;
                }
                Task::none()
            }
            Message::ConfirmFilePasswordChanged(s) => {
                if let Some(d) = &mut self.active_confirm {
                    d.file_password = s;
                }
                Task::none()
            }
            Message::ConfirmPrivacySelected(choice) => {
                if let Some(d) = &mut self.active_confirm {
                    d.privacy = Some(choice.0);
                }
                Task::none()
            }
            Message::ConfirmPrivacyForSite => {
                let chosen = self.active_confirm.as_ref();
                match chosen.and_then(|d| d.site().zip(d.privacy)) {
                    Some((site, mode)) => self.set_privacy_rule(site, mode),
                    None => Task::none(),
                }
            }
            Message::ConfirmExpandPlaylist => {
                let Some(draft) = self.active_confirm.take() else {
                    return Task::none();
                };
                let dismiss = self.dismiss_draft(&draft);
                if let Some(playlist) = draft.media_probe {
                    let folder = catchyall_core::engine::sanitize_filename(&playlist.title);
                    let items = playlist
                        .entries
                        .into_iter()
                        .map(|entry| GrabbedLink {
                            id: Uuid::new_v4(),
                            url: entry.url,
                            filename: catchyall_core::engine::sanitize_filename(&entry.title),
                            is_media: true,
                            total_size: None,
                            duration_secs: entry.duration_secs,
                            available_heights: playlist.available_heights.clone(),
                            headers: draft.headers.clone(),
                            probe: None,
                            selected: true,
                            playlist_title: Some(folder.clone()),
                        })
                        .collect();
                    self.enqueue_grabbed(items, self.links_next_order);
                    self.links_next_order += 1;
                }
                if self.active_confirm.is_none() {
                    self.pop_next_confirmation();
                }
                dismiss
            }
            Message::BrowseFolder(target) => {
                let initial_dir = match &target {
                    FolderPickTarget::ConfirmDest => self
                        .active_confirm
                        .as_ref()
                        .map(|d| PathBuf::from(&d.dest_dir))
                        .unwrap_or_else(|| self.settings.default_download_dir.clone()),
                    FolderPickTarget::FollowDest => PathBuf::from(&self.follow_dest),
                    FolderPickTarget::SettingsDefaultDest => {
                        PathBuf::from(&self.settings_default_dest_input)
                    }
                    FolderPickTarget::SettingsPartials => {
                        PathBuf::from(&self.settings_partials_input)
                    }
                    FolderPickTarget::SettingsCategory(idx) => self
                        .settings_category_inputs
                        .get(*idx)
                        .map(|(_, _, p)| PathBuf::from(p))
                        .unwrap_or_else(|| self.settings.default_download_dir.clone()),
                };
                Task::perform(
                    async move {
                        let mut dialog = rfd::AsyncFileDialog::new();
                        if initial_dir.exists() {
                            dialog = dialog.set_directory(&initial_dir);
                        }
                        dialog.pick_folder().await.map(|h| h.path().to_path_buf())
                    },
                    move |picked| Message::FolderPicked(target.clone(), picked),
                )
            }
            Message::FolderPicked(target, Some(path)) => {
                let s = path.to_string_lossy().into_owned();
                match target {
                    FolderPickTarget::ConfirmDest => {
                        if let Some(d) = &mut self.active_confirm {
                            d.dest_dir = s;
                        }
                    }
                    FolderPickTarget::FollowDest => self.follow_dest = s,
                    FolderPickTarget::SettingsDefaultDest => self.settings_default_dest_input = s,
                    FolderPickTarget::SettingsPartials => self.settings_partials_input = s,
                    FolderPickTarget::SettingsCategory(idx) => {
                        if let Some(entry) = self.settings_category_inputs.get_mut(idx) {
                            entry.2 = s;
                        }
                    }
                }
                Task::none()
            }
            Message::FolderPicked(_, None) => Task::none(),
            Message::ConfirmSubmit { start_immediately } => {
                let Some(draft) = self.active_confirm.take() else {
                    return Task::none();
                };
                self.pop_next_confirmation();
                self.leave_if_all_confirmed();
                self.submit_draft(draft, start_immediately)
            }
            Message::ConfirmOpenQueued(key) => {
                if let Some(draft) = self.take_queued(key) {
                    self.confirm_now(draft);
                }
                Task::none()
            }
            Message::ConfirmStartQueued(key) => match self.take_queued(key) {
                Some(draft) => self.submit_draft(draft, true),
                None => Task::none(),
            },
            Message::ConfirmCancelQueued(key) => match self.take_queued(key) {
                Some(draft) => self.dismiss_draft(&draft),
                None => Task::none(),
            },
            Message::ConfirmAll(action) => {
                let start = action != BulkAction::Cancel;
                let filter = std::mem::take(&mut self.confirm_filter);
                let mut drafts = Vec::new();
                if filter.trim().is_empty() {
                    drafts.extend(self.active_confirm.take());
                    if !start && self.is_analyzing() {
                        self.stop_analysis();
                    }
                }
                let (chosen, others): (Vec<_>, Vec<_>) = std::mem::take(&mut self.confirm_queue)
                    .into_iter()
                    .partition(|d| d.matches(&filter));
                drafts.extend(chosen);
                // The open one is the first that answered, maybe not the first of the links
                if let Some(open) = drafts.first().and_then(|d| d.order) {
                    let before = drafts[1..]
                        .iter()
                        .take_while(|d| d.order.is_some_and(|o| o < open))
                        .count();
                    drafts[..=before].rotate_left(1);
                }
                self.confirm_queue = others.into();
                if self.active_confirm.is_none() {
                    self.pop_next_confirmation();
                }
                if start {
                    self.leave_if_all_confirmed();
                }
                if std::mem::take(&mut self.confirm_numbered) && start {
                    let width = if drafts.len() >= 1000 { 4 } else { 3 };
                    for (n, d) in drafts.iter_mut().enumerate() {
                        d.filename = format!("{:0width$} - {}", n + 1, d.filename);
                    }
                }
                let requests: Vec<IpcRequest> = drafts
                    .into_iter()
                    .filter_map(|draft| {
                        if start {
                            Some(draft.into_request(action == BulkAction::Download))
                        } else {
                            let request_id = draft.request_id?;
                            Some(IpcRequest::DismissConfirmation { request_id })
                        }
                    })
                    .collect();
                // One after the other: the list keeps the order in which they were sent
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        let mut result = Ok(());
                        for request in requests {
                            match send_request(&sock, &request).await {
                                Ok(IpcResponse::Error { message }) => result = Err(message),
                                Ok(_) => {}
                                Err(e) => result = Err(e.to_string()),
                            }
                        }
                        result
                    },
                    Message::IpcActionDone,
                )
            }
            Message::ConfirmNumberedToggled(on) => {
                self.confirm_numbered = on;
                Task::none()
            }
            Message::ConfirmFilterChanged(filter) => {
                self.confirm_filter = filter;
                Task::none()
            }
            Message::ConfirmShareQuality => {
                let Some(from) = self.active_confirm.as_ref().filter(|d| d.has_quality()) else {
                    return Task::none();
                };
                for d in self.confirm_queue.iter_mut().filter(|d| d.has_quality()) {
                    if d.media_mode != from.media_mode {
                        d.set_media_mode(from.media_mode, &self.settings);
                    }
                    d.quality = from.quality.clone();
                    d.format.clone_from(&from.format);
                    d.sub_lang = from.sub_lang;
                    d.embed_metadata = from.embed_metadata;
                    d.sponsorblock_remove = from.sponsorblock_remove;
                    d.prefix_upload_date = from.prefix_upload_date;
                }
                self.status_banner = Some(
                    t(
                        "Quality applied to all the videos.",
                        "Qualità applicata a tutti i video.",
                    )
                    .into(),
                );
                Task::none()
            }
            Message::ConfirmShareFolder => {
                if let Some(from) = &self.active_confirm {
                    for d in &mut self.confirm_queue {
                        d.dest_dir.clone_from(&from.dest_dir);
                    }
                }
                Task::none()
            }
            Message::FoldersChecked(states) => {
                self.folder_states = states;
                Task::none()
            }
            Message::ConfirmCancel => {
                if let Some(draft) = self.active_confirm.take() {
                    self.pop_next_confirmation();
                    return self.dismiss_draft(&draft);
                }
                Task::none()
            }

            // Links to add
            Message::LinksInputChanged(s) => {
                self.links_input = s;
                Task::none()
            }
            Message::LinksImportTxt => Task::perform(
                async move {
                    rfd::AsyncFileDialog::new()
                        .add_filter(t("Text list", "Elenco di testo"), &["txt", "lst"])
                        .pick_file()
                        .await
                        .map(|h| h.path().to_path_buf())
                },
                Message::LinksTxtPicked,
            ),
            Message::LinksTxtPicked(Some(path)) => match std::fs::read_to_string(&path) {
                Ok(content) => {
                    let urls: Vec<String> = content
                        .lines()
                        .map(str::trim)
                        .filter(|l| l.starts_with("http://") || l.starts_with("https://"))
                        .map(String::from)
                        .collect();
                    if urls.is_empty() {
                        self.status_banner = Some(
                            t(
                                "No valid URLs found in the .txt file",
                                "Nessun URL valido trovato nel file .txt",
                            )
                            .into(),
                        );
                        return Task::none();
                    }
                    self.analyze_links(urls)
                }
                Err(e) => {
                    self.status_banner = Some(tr!(
                        "Error reading the file: {e}",
                        "Errore lettura file: {e}"
                    ));
                    Task::none()
                }
            },
            Message::LinksTxtPicked(None) => Task::none(),
            Message::LinksAnalyze => {
                let urls: Vec<String> = self
                    .links_input
                    .split_whitespace()
                    .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
                    .map(|s| s.to_string())
                    .collect();
                if urls.is_empty() {
                    if !self.links_input.trim().is_empty() {
                        self.status_banner = Some(
                            t(
                                "Links must start with http:// or https://",
                                "I link devono iniziare con http:// o https://",
                            )
                            .into(),
                        );
                    }
                    return iced::widget::text_input::focus(LINKS_INPUT_ID);
                }
                // Ready for the next link
                let focus = iced::widget::text_input::focus(LINKS_INPUT_ID);
                self.links_input.clear();
                self.status_banner = None;
                if let [url] = urls.as_slice() {
                    if gallery::gallery_url(url).is_some() {
                        self.confirm_gallery(url.clone());
                        return Task::none();
                    }
                    return Task::batch([self.probe_link(url.clone()), focus]);
                }
                Task::batch([self.analyze_links(urls), focus])
            }
            Message::LinksAnalyzed {
                batch,
                order,
                result,
            } => {
                if batch != self.links_batch {
                    return Task::none(); // Stopped meanwhile
                }
                self.links_running -= 1;
                self.links_done += 1;
                match result {
                    Ok(mut items) => {
                        // A web page among many links is not something to download
                        if self.links_total > 1 {
                            let found = items.len();
                            items.retain(|item| !is_web_page(item));
                            self.links_pages += found - items.len();
                        }
                        if let [item] = items.as_mut_slice() {
                            self.name_after_page(item, order);
                        }
                        self.enqueue_grabbed(items, order);
                    }
                    Err(e) => self.status_banner = Some(tr!("Analysis: {e}", "Analisi: {e}")),
                }
                self.analyze_next()
            }
            Message::LinksStop => {
                self.stop_analysis();
                Task::none()
            }

            // Followed links
            Message::FollowUrlChanged(s) => {
                self.set_follow_url(s);
                Task::none()
            }
            Message::FollowIntervalChanged(i) => {
                self.follow_interval = i;
                Task::none()
            }
            Message::FollowDestChanged(s) => {
                self.follow_dest = s;
                Task::none()
            }
            Message::FollowMediaModeChanged(mode) => {
                self.follow_media_mode = mode;
                self.follow_format = if mode.is_video() { "mp4" } else { "mp3" }.into();
                Task::none()
            }
            Message::FollowQualityChanged(q) => {
                self.follow_quality = q;
                Task::none()
            }
            Message::FollowFormatChanged(f) => {
                self.follow_format = f;
                Task::none()
            }
            Message::FollowSubLangChanged(lang) => {
                self.follow_sub_lang = lang;
                Task::none()
            }
            Message::FollowOriginalsToggled(v) => {
                self.follow_originals = v;
                Task::none()
            }
            Message::FollowAutoToggled(v) => {
                self.follow_auto = v;
                Task::none()
            }
            Message::FollowFromLinks => {
                if let Some(url) = self.links_input.split_whitespace().next() {
                    let url = url.to_string();
                    self.links_input.clear();
                    self.set_follow_url(url);
                }
                self.go_to(Screen::Follows);
                Task::none()
            }
            Message::FollowSubmit => {
                let url = self.follow_url.trim().to_string();
                if url.is_empty() || self.follow_busy {
                    return Task::none();
                }
                self.follow_busy = true;
                self.status_banner = None;
                let follow = NewFollow {
                    url,
                    interval_minutes: self.follow_interval.0,
                    dest_dir: PathBuf::from(&self.follow_dest),
                    media_options: Some(MediaOptions {
                        mode: self.follow_media_mode.to_core(),
                        max_height: self.follow_quality.max_height,
                        format: self.follow_format.clone(),
                        sub_lang: self
                            .follow_media_mode
                            .has_subtitles()
                            .then(|| self.follow_sub_lang.value.to_string()),
                        embed_metadata: true,
                        sponsorblock_remove: false,
                        clip_range: None,
                        prefix_upload_date: false,
                        originals_only: self.follow_originals,
                    }),
                    auto_download: self.follow_auto,
                };
                let sock = self.paths.socket_path.clone();
                let (task, handle) = Task::perform(
                    async move {
                        match send_request(&sock, &IpcRequest::AddFollow { follow }).await {
                            Ok(IpcResponse::Error { message }) => Err(message),
                            Ok(_) => Ok(()),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    Message::FollowAdded,
                )
                .abortable();
                self.follow_adding = Some(handle);
                task
            }
            Message::FollowCancel => {
                if let Some(adding) = self.follow_adding.take() {
                    adding.abort();
                }
                self.follow_busy = false;
                self.follow_url.clear();
                self.status_banner = None;
                Task::none()
            }
            Message::FollowAdded(result) => {
                self.follow_adding = None;
                self.follow_busy = false;
                match result {
                    Ok(()) => self.follow_url.clear(),
                    Err(e) => self.status_banner = Some(e),
                }
                Task::none()
            }
            Message::FollowUpdate(id, interval, auto_download, paused) => {
                self.send_ipc(IpcRequest::UpdateFollow {
                    id,
                    interval_minutes: interval.0,
                    auto_download,
                    paused,
                })
            }
            Message::FollowCheck(id) => self.send_ipc(IpcRequest::CheckFollow { id }),
            Message::FollowRemove(id) => self.send_ipc(IpcRequest::RemoveFollow { id }),

            // Per-download actions
            Message::PauseDownload(id) => self.send_ipc(IpcRequest::Pause { id }),
            Message::Watch(id) => {
                self.status_banner = None;
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        let url = match send_request(&sock, &IpcRequest::Watch { id }).await {
                            Ok(IpcResponse::Ok { message: Some(url) }) => url,
                            Ok(IpcResponse::Error { message }) => return Err(message),
                            Ok(_) => {
                                return Err(t(
                                    "Unexpected reply from the daemon",
                                    "Risposta inattesa dal daemon",
                                )
                                .into());
                            }
                            Err(e) => return Err(e.to_string()),
                        };
                        tokio::task::spawn_blocking(move || crate::player::open(&url))
                            .await
                            .unwrap_or_else(|e| Err(e.to_string()))
                    },
                    Message::WatchOpened,
                )
            }
            Message::WatchOpened(result) => {
                self.status_banner = result.err();
                Task::none()
            }
            Message::KeepDespiteChecksum(id) => {
                self.send_ipc(IpcRequest::KeepDespiteChecksum { id })
            }
            Message::AutoVerifyToggled(enabled) => {
                self.settings.auto_verify_checksum = enabled;
                self.save_current_settings()
            }
            Message::VpnOnlyToggled(enabled) => {
                self.settings.vpn_only = enabled;
                self.save_current_settings()
            }
            Message::VpnInterfaceSelected(name) => {
                self.settings.vpn_interface = (name != self.vpn_auto_label()).then_some(name);
                self.save_current_settings()
            }
            Message::PauseOnMeteredToggled(enabled) => {
                self.settings.pause_on_metered = enabled;
                self.save_current_settings()
            }
            Message::ReleaseVault(mount) => self.send_ipc(IpcRequest::ReleaseVault { mount }),
            Message::ResumeDownload(id) => self.send_ipc(IpcRequest::Resume { id }),
            Message::CancelDownload(id) => self.send_ipc(IpcRequest::Cancel { id }),
            Message::CopyDownloadUrl(url) => {
                self.status_banner =
                    Some(t("URL copied to clipboard.", "URL copiato negli appunti.").into());
                clipboard::write(url)
            }
            Message::ChangePriority(id, delta) => {
                self.send_ipc(IpcRequest::SetPriority { id, delta })
            }
            Message::OpenUpdateLinkModal(id, filename) => {
                self.update_link_draft = Some(UpdateLinkDraft {
                    download_id: id,
                    filename,
                    new_url: String::new(),
                });
                self.go_to(Screen::UpdateLink);
                Task::none()
            }
            Message::UpdateLinkInputChanged(s) => {
                if let Some(d) = &mut self.update_link_draft {
                    d.new_url = s;
                }
                Task::none()
            }
            Message::SubmitUpdateLink => {
                self.go_back();
                if let Some(draft) = self.update_link_draft.take() {
                    let url = draft.new_url.trim().to_string();
                    if !url.is_empty() {
                        return self.send_ipc(IpcRequest::UpdateLink {
                            id: draft.download_id,
                            new_url: url,
                            headers: None,
                        });
                    }
                }
                Task::none()
            }
            Message::CloseUpdateLinkModal => {
                self.update_link_draft = None;
                self.go_back();
                Task::none()
            }

            // Session completed
            Message::OpenFolder(path) => {
                let dir = path.parent().map(|p| p.to_path_buf()).unwrap_or(path);
                let _ = std::process::Command::new("xdg-open").arg(dir).spawn();
                Task::none()
            }
            Message::ClearSessionCompleted => {
                self.session_completed.clear();
                Task::none()
            }

            // Settings
            Message::SelectSettingsTab(tab) => {
                self.settings_tab = tab;
                Task::none()
            }
            Message::CloseSettings => {
                self.apply_settings_to_inputs(&self.settings.clone());
                self.go_back();
                Task::none()
            }
            Message::SettingsMaxConcurrentChanged(s) => {
                self.settings_max_concurrent_input = s;
                Task::none()
            }
            Message::SettingsConnsChanged(s) => {
                self.settings_conns_input = s;
                Task::none()
            }
            Message::SettingsPartialsChanged(s) => {
                self.settings_partials_input = s;
                Task::none()
            }
            Message::SettingsDefaultDestChanged(s) => {
                self.settings_default_dest_input = s;
                Task::none()
            }
            Message::SettingsCategoryDestChanged(idx, s) => {
                if let Some(entry) = self.settings_category_inputs.get_mut(idx) {
                    entry.2 = s;
                }
                Task::none()
            }
            Message::SettingsCategoryClear(idx) => {
                if let Some(entry) = self.settings_category_inputs.get_mut(idx) {
                    entry.2.clear();
                }
                Task::none()
            }
            Message::SettingsProxyChanged(s) => {
                self.settings_proxy_input = s;
                Task::none()
            }
            Message::SettingsThemeSelected(t) => {
                self.settings_theme = t;
                self.settings.theme = t.to_core();
                Task::none()
            }
            Message::SettingsLanguageSelected(l) => {
                self.settings_language = l;
                self.settings.language = l.to_core();
                set_language(self.settings.language);
                self.sync_tray_state();
                // Applied at once: the messages of the daemon follow it too
                self.send_ipc(IpcRequest::UpdateSettings {
                    settings: self.settings.clone(),
                })
            }
            Message::SettingsConflictSelected(c) => {
                self.settings_conflict = c;
                Task::none()
            }
            Message::SettingsCookiesBrowserSelected(b) => {
                self.settings_cookies_browser = b;
                Task::none()
            }
            Message::SettingsScheduleEnabledToggled(v) => {
                self.settings_sched_enabled = v;
                Task::none()
            }
            Message::SettingsScheduleStartChanged(s) => {
                self.settings_sched_start = s;
                Task::none()
            }
            Message::SettingsScheduleEndChanged(s) => {
                self.settings_sched_end = s;
                Task::none()
            }
            Message::SettingsSchedulePauseOutsideToggled(v) => {
                self.settings_sched_pause_outside = v;
                Task::none()
            }
            Message::SettingsDebridProviderSelected(p) => {
                self.settings_debrid_provider = p;
                self.debrid_test_status = None;
                Task::none()
            }
            Message::SettingsDebridApiKeyChanged(s) => {
                self.settings_debrid_api_key = s;
                Task::none()
            }
            Message::SettingsDebridEndpointChanged(s) => {
                self.settings_debrid_endpoint = s;
                Task::none()
            }
            Message::SettingsDebridMethodSelected(m) => {
                self.settings_debrid_method = m;
                Task::none()
            }
            Message::SettingsDebridAuthHeaderChanged(s) => {
                self.settings_debrid_auth_header = s;
                Task::none()
            }
            Message::SettingsDebridJsonPathChanged(s) => {
                self.settings_debrid_json_path = s;
                Task::none()
            }
            Message::TestDebridConnection => {
                let config = DebridConfig {
                    provider: self.settings_debrid_provider.to_core(),
                    api_key: self.settings_debrid_api_key.trim().to_string(),
                    custom_endpoint: self.settings_debrid_endpoint.trim().to_string(),
                    custom_method: self.settings_debrid_method.clone(),
                    custom_auth_header: self.settings_debrid_auth_header.trim().to_string(),
                    custom_json_path: self.settings_debrid_json_path.trim().to_string(),
                };
                self.debrid_test_status =
                    Some(t("Checking API key...", "Verifica API Key in corso...").into());
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        match send_request(&sock, &IpcRequest::TestDebrid { config }).await {
                            Ok(IpcResponse::Ok { message }) => {
                                Ok(message.unwrap_or_else(|| "OK".into()))
                            }
                            Ok(IpcResponse::Error { message }) => Err(message),
                            Ok(_) => Err(t("Unexpected response", "Risposta inattesa").into()),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    Message::DebridTestCompleted,
                )
            }
            Message::DebridTestCompleted(res) => {
                self.debrid_test_status = Some(match res {
                    Ok(msg) => format!("✓ {msg}"),
                    Err(e) => format!("✗ {e}"),
                });
                Task::none()
            }
            Message::CopyMcpConfig => {
                let snippet = mcp_config_snippet();
                self.status_banner = Some(
                    t(
                        "MCP JSON configuration copied to clipboard!",
                        "Configurazione JSON MCP copiata negli appunti!",
                    )
                    .into(),
                );
                clipboard::write(snippet)
            }
            Message::SaveSettings => {
                let mut next = self.settings.clone();
                if let Ok(v) = self.settings_max_concurrent_input.trim().parse::<usize>() {
                    next.max_concurrent = v.clamp(1, 16);
                }
                if let Ok(v) = self.settings_conns_input.trim().parse::<usize>() {
                    next.connections_per_download = v.clamp(1, 16);
                }
                if !self.settings_partials_input.trim().is_empty() {
                    next.partials_dir = PathBuf::from(self.settings_partials_input.trim());
                }
                if !self.settings_default_dest_input.trim().is_empty() {
                    next.default_download_dir =
                        PathBuf::from(self.settings_default_dest_input.trim());
                }
                for (idx, (_, _, path_str)) in self.settings_category_inputs.iter().enumerate() {
                    if let Some(cat) = next.categories.get_mut(idx) {
                        let trimmed = path_str.trim();
                        cat.dest_dir = if trimmed.is_empty() {
                            None
                        } else {
                            Some(PathBuf::from(trimmed))
                        };
                    }
                }
                let proxy = self.settings_proxy_input.trim().to_string();
                next.proxy_url = if proxy.is_empty() { None } else { Some(proxy) };
                next.theme = self.settings_theme.to_core();
                next.language = self.settings_language.to_core();
                next.conflict_policy = self.settings_conflict.to_core();
                next.ytdlp_cookies_browser = if self.settings_cookies_browser == "None" {
                    None
                } else {
                    Some(self.settings_cookies_browser.clone())
                };
                next.schedule = ScheduleConfig {
                    enabled: self.settings_sched_enabled,
                    start_hour: self
                        .settings_sched_start
                        .trim()
                        .parse::<u8>()
                        .unwrap_or(1)
                        .min(23),
                    end_hour: self
                        .settings_sched_end
                        .trim()
                        .parse::<u8>()
                        .unwrap_or(7)
                        .min(23),
                    pause_outside_window: self.settings_sched_pause_outside,
                };
                next.debrid = DebridConfig {
                    provider: self.settings_debrid_provider.to_core(),
                    api_key: self.settings_debrid_api_key.trim().to_string(),
                    custom_endpoint: self.settings_debrid_endpoint.trim().to_string(),
                    custom_method: self.settings_debrid_method.clone(),
                    custom_auth_header: self.settings_debrid_auth_header.trim().to_string(),
                    custom_json_path: self.settings_debrid_json_path.trim().to_string(),
                };
                self.settings = next.clone();
                self.go_back();
                self.send_ipc(IpcRequest::UpdateSettings { settings: next })
            }

            // Privacy & Vault
            Message::PrivacyModeSelected(choice) => {
                self.settings_privacy_mode = choice;
                self.privacy_pending_disable = false;
                Task::none()
            }
            Message::PrivacyPassphraseChanged(s) => {
                self.privacy_passphrase_input = s;
                Task::none()
            }
            Message::PrivacyPassphraseConfirmChanged(s) => {
                self.privacy_passphrase_confirm_input = s;
                Task::none()
            }
            Message::PrivacyPickKeyfile(target) => Task::perform(
                async move {
                    let picked = rfd::AsyncFileDialog::new()
                        .pick_file()
                        .await
                        .map(|h| h.path().to_path_buf());
                    (target, picked)
                },
                |(t, p)| Message::PrivacyKeyfilePicked(t, p),
            ),
            Message::PrivacyKeyfilePicked(target, Some(path)) => {
                match catchyall_core::vault::passphrase_from_keyfile(&path) {
                    Ok(val) => {
                        match target {
                            KeyfileTarget::MainPassphrase => {
                                self.privacy_passphrase_input = val.clone();
                                self.privacy_passphrase_confirm_input = val;
                            }
                            KeyfileTarget::ChangeCurrent => {
                                self.privacy_change_current_input = val;
                            }
                            KeyfileTarget::ChangeNew => {
                                self.privacy_change_new_input = val.clone();
                                self.privacy_change_confirm_input = val;
                            }
                        }
                        self.status_banner = Some(
                            t(
                                "Key loaded from file (RAM only, path not saved).",
                                "Chiave caricata dal file (solo in RAM, percorso non salvato).",
                            )
                            .into(),
                        );
                    }
                    Err(e) => {
                        self.status_banner = Some(tr!(
                            "Error reading the key file: {e}",
                            "Errore lettura file chiave: {e}"
                        ));
                    }
                }
                Task::none()
            }
            Message::PrivacyKeyfilePicked(_, None) => Task::none(),
            Message::PrivacyApplyMode => {
                let target = self.settings_privacy_mode.to_core();
                let pass = self.privacy_passphrase_input.clone();
                let has_master = self.settings.privacy.master_salt.is_some();
                if pass.is_empty() {
                    self.status_banner = Some(
                        t("Enter the Master Passphrase (or load a .txt keyfile) to apply.", "Inserisci la Master Passphrase (o caricala da file .txt) per applicare.")
                            .into(),
                    );
                    return Task::none();
                }
                if !has_master {
                    let confirm = self.privacy_passphrase_confirm_input.as_str();
                    if pass != confirm {
                        self.status_banner = Some(
                            t(
                                "Passphrases do not match. Please try again.",
                                "Le due passphrase non coincidono. Riprova.",
                            )
                            .into(),
                        );
                        return Task::none();
                    }
                }
                if target == PrivacyMode::Off
                    && self.settings.privacy.mode != PrivacyMode::Off
                    && !self.vault_items.is_empty()
                {
                    self.privacy_pending_disable = true;
                    return Task::none();
                }
                self.privacy_pending_disable = false;
                self.send_privacy_ipc(IpcRequest::SetPrivacyMode {
                    mode: target,
                    passphrase: pass,
                    unlock_existing_vault: false,
                })
            }
            Message::PrivacyConfirmDisable { unlock_all } => {
                let pass = self.privacy_passphrase_input.clone();
                self.privacy_pending_disable = false;
                self.send_privacy_ipc(IpcRequest::SetPrivacyMode {
                    mode: PrivacyMode::Off,
                    passphrase: pass,
                    unlock_existing_vault: unlock_all,
                })
            }
            Message::PrivacyCancelDisable => {
                self.privacy_pending_disable = false;
                Task::none()
            }
            Message::PrivacyToggleChangeMaster => {
                self.privacy_show_change_master = !self.privacy_show_change_master;
                if !self.privacy_show_change_master {
                    self.privacy_change_current_input.clear();
                    self.privacy_change_new_input.clear();
                    self.privacy_change_confirm_input.clear();
                }
                Task::none()
            }
            Message::PrivacyChangeCurrentChanged(s) => {
                self.privacy_change_current_input = s;
                Task::none()
            }
            Message::PrivacyChangeNewChanged(s) => {
                self.privacy_change_new_input = s;
                Task::none()
            }
            Message::PrivacyChangeConfirmChanged(s) => {
                self.privacy_change_confirm_input = s;
                Task::none()
            }
            Message::PrivacySubmitChangeMaster => {
                let cur = self.privacy_change_current_input.clone();
                let new_pw = self.privacy_change_new_input.clone();
                let conf = self.privacy_change_confirm_input.as_str();
                if cur.is_empty() || new_pw.is_empty() {
                    self.status_banner = Some(
                        t(
                            "Enter both current and new Master Passphrase.",
                            "Inserisci sia la Master Passphrase attuale che quella nuova.",
                        )
                        .into(),
                    );
                    return Task::none();
                }
                if new_pw != conf {
                    self.status_banner = Some(
                        t(
                            "New passphrase and confirmation do not match.",
                            "La nuova passphrase e la conferma non coincidono.",
                        )
                        .into(),
                    );
                    return Task::none();
                }
                self.send_privacy_ipc(IpcRequest::ChangeMasterPassphrase {
                    current_passphrase: cur,
                    new_passphrase: new_pw,
                })
            }
            Message::PrivacyRequestResetMaster => {
                let pass = self.privacy_passphrase_input.clone();
                if pass.is_empty() {
                    self.status_banner = Some(
                        t("Enter the current Master Passphrase above (or load keyfile) before deleting it.", "Inserisci prima la Master Passphrase attuale nel campo sopra (o caricala da file) per eliminarla.")
                            .into(),
                    );
                    return Task::none();
                }
                self.privacy_pending_reset = true;
                self.privacy_pending_disable = false;
                Task::none()
            }
            Message::PrivacyConfirmResetMaster { unlock_all } => {
                let pass = self.privacy_passphrase_input.clone();
                self.privacy_pending_reset = false;
                self.send_privacy_ipc(IpcRequest::ResetMasterPassphrase {
                    current_passphrase: pass,
                    unlock_existing_vault: unlock_all,
                })
            }
            Message::PrivacyCancelResetMaster => {
                self.privacy_pending_reset = false;
                Task::none()
            }
            Message::PrivacyUnlockSession => {
                let pass = self.privacy_passphrase_input.clone();
                if pass.is_empty() {
                    self.status_banner = Some(
                        t(
                            "Enter Master Passphrase or load from .txt file.",
                            "Inserisci la Master Passphrase o caricala da file .txt.",
                        )
                        .into(),
                    );
                    return Task::none();
                }
                self.send_privacy_ipc(IpcRequest::UnlockPrivacySession { passphrase: pass })
            }
            Message::PrivacyLockSession => {
                self.privacy_passphrase_input.clear();
                self.privacy_reveal_names = false;
                self.vault_item_passwords.clear();
                self.send_privacy_ipc(IpcRequest::LockPrivacySession)
            }
            Message::PrivacySiteChanged(s) => {
                self.privacy_site_input = s;
                Task::none()
            }
            Message::PrivacySiteModeSelected(choice) => {
                self.privacy_site_mode = choice;
                Task::none()
            }
            Message::PrivacySiteAdd => {
                match catchyall_core::privacy::site_of(&self.privacy_site_input) {
                    Some(site) => self.set_privacy_rule(site, self.privacy_site_mode.0),
                    None => {
                        self.status_banner = Some(
                            t(
                                "Write a site, for example example.com",
                                "Scrivi un sito, per esempio example.com",
                            )
                            .into(),
                        );
                        Task::none()
                    }
                }
            }
            Message::PrivacySiteRemove(site) => {
                self.settings.privacy_rules.retain(|r| r.site != site);
                self.save_current_settings()
            }
            Message::VaultAutoLockSelected(preset) => {
                self.settings.vault_auto_lock_minutes = preset.0;
                self.save_current_settings()
            }
            Message::VaultLockWithScreenToggled(enabled) => {
                self.settings.vault_lock_with_screen = enabled;
                self.save_current_settings()
            }
            Message::PrivacyToggleReveal => {
                if self.can_reveal_names() {
                    self.privacy_reveal_names = !self.privacy_reveal_names;
                }
                Task::none()
            }
            Message::VaultItemPasswordChanged(id, pw) => {
                self.vault_item_passwords.insert(id, pw);
                Task::none()
            }
            Message::DownloadPasswordSubmit(id) => {
                match self
                    .vault_item_passwords
                    .remove(&id)
                    .filter(|s| !s.is_empty())
                {
                    Some(password) => self.send_ipc(IpcRequest::SetFilePassword { id, password }),
                    None => Task::none(),
                }
            }
            Message::VaultUnlockItem(id) => {
                let item_pw = self
                    .vault_item_passwords
                    .remove(&id)
                    .filter(|s| !s.is_empty());
                let fallback_pw = if item_pw.is_some() {
                    item_pw
                } else if self.privacy_passphrase_input.is_empty() {
                    None
                } else {
                    Some(self.privacy_passphrase_input.clone())
                };
                self.send_privacy_ipc(IpcRequest::UnlockVaultItem {
                    id,
                    passphrase: fallback_pw,
                })
            }
            Message::VaultUnlockAll => self.send_privacy_ipc(IpcRequest::UnlockAllVault),
            Message::VaultLocate(id) => {
                let item = self.vault_items.iter().find(|i| i.id == id);
                let start = item.map(|i| i.dest_dir.clone()).filter(|d| d.is_dir());
                let title = item.map(|i| i.vault_filename.clone()).unwrap_or_default();
                Task::perform(
                    async move {
                        let mut dialog = rfd::AsyncFileDialog::new().set_title(title);
                        if let Some(dir) = start {
                            dialog = dialog.set_directory(dir);
                        }
                        dialog.pick_file().await.map(|h| h.path().to_path_buf())
                    },
                    move |file| Message::VaultLocated(id, file),
                )
            }
            Message::VaultLocated(id, Some(file)) => {
                self.send_privacy_ipc(IpcRequest::LocateVaultItem { id, file })
            }
            Message::VaultLocated(_, None) => Task::none(),
            Message::VaultListed(items) => {
                self.vault_items = items;
                Task::none()
            }
            Message::VaultDeleteItem(id) => {
                self.vault_item_passwords.remove(&id);
                self.send_privacy_ipc(IpcRequest::DeleteVaultItem { id })
            }
            Message::PrivacyActionDone(Ok(msg)) => {
                self.privacy_passphrase_input.clear();
                self.privacy_passphrase_confirm_input.clear();
                self.privacy_change_current_input.clear();
                self.privacy_change_new_input.clear();
                self.privacy_change_confirm_input.clear();
                self.privacy_show_change_master = false;
                self.privacy_pending_reset = false;
                self.status_banner = Some(match msg {
                    Some(m) => format!("✓ {m}"),
                    None => t(
                        "Privacy/Vault operation completed.",
                        "Operazione Privacy/Vault completata.",
                    )
                    .into(),
                });
                Task::none()
            }
            Message::PrivacyActionDone(Err(e)) => {
                self.status_banner = Some(format!("Privacy/Vault: {e}"));
                self.refresh_vault()
            }
        }
    }

    pub fn view(&self, _id: window::Id) -> Element<'_, Message> {
        let current_preset = SPEED_PRESETS
            .iter()
            .copied()
            .find(|p| p.bps == self.settings.speed_limit_bps)
            .unwrap_or(SPEED_PRESETS[0]);

        let dl_tab_label = format!("{} ({})", t("Downloads", "Download"), self.downloads.len());
        let to_confirm = self.confirm_queue.len() + usize::from(self.active_confirm.is_some());
        let links_tab_label = match to_confirm {
            0 => "+ Link".to_string(),
            n => format!("+ Link ({n})"),
        };

        let follow_tab_label = match self.follows.len() {
            0 => t("Followed", "Seguiti").to_string(),
            n => format!("{} ({n})", t("Followed", "Seguiti")),
        };

        // Navigation: each button shows its own screen, and only that one
        let nav = |label: String, target: Screen, message: Message| {
            button(text(label).size(14))
                .on_press(message)
                .padding([7, 12])
                .style(if self.screen == target {
                    button::primary
                } else {
                    button::secondary
                })
        };
        let tab = |label: String, target: Screen| nav(label, target, Message::SelectTab(target));

        let mut toolbar = row![
            tab(dl_tab_label, Screen::Downloads),
            tab(links_tab_label, Screen::Links),
            tab(follow_tab_label, Screen::Follows),
        ]
        .spacing(7)
        .align_y(Alignment::Center);

        if !self.vault_items.is_empty()
            || self.settings.privacy.mode != PrivacyMode::Off
            || self
                .settings
                .privacy_rules
                .iter()
                .any(|r| r.mode.uses_vault())
            || self.downloads.iter().any(|d| d.privacy.uses_vault())
            || self.screen == Screen::Vault
        {
            let vault_label = if self.vault_items.is_empty() {
                "Vault".to_string()
            } else {
                format!("Vault ({})", self.vault_items.len())
            };
            toolbar = toolbar.push(tab(vault_label, Screen::Vault));
        }

        toolbar = toolbar
            .push(Space::with_width(Length::Fill))
            .push(nav(
                t("Settings", "Impostazioni").into(),
                Screen::Settings,
                Message::ToggleSettings,
            ))
            .push(
                button(text(t("Quit", "Esci")).size(14))
                    .on_press(Message::QuitApp)
                    .padding([7, 12])
                    .style(button::secondary),
            );

        let mut body = column![toolbar, horizontal_rule(1)].spacing(10);

        if let Some(err) = &self.status_banner {
            body = body.push(
                container(text(err).size(13).color(Color::from_rgb(1.0, 0.65, 0.55)))
                    .padding(8)
                    .width(Length::Fill)
                    .style(card_style),
            );
        }

        let content = match self.screen {
            Screen::Downloads => self.view_downloads_tab(),
            Screen::Links => self.view_links_tab(),
            Screen::Follows => self.view_follows_tab(),
            Screen::Vault => self.view_vault_tab(),
            Screen::Settings => self.view_settings_panel(),
            Screen::UpdateLink => match &self.update_link_draft {
                Some(draft) => self.view_update_link_panel(draft),
                None => self.view_downloads_tab(),
            },
        };
        body = body.push(container(content).height(Length::Fill));

        // Bottom status bar with live free disk space
        let post_choice = PostQueueChoice::from_core(self.post_queue_action);
        let free_label =
            catchyall_core::config::free_space_bytes(&self.settings.default_download_dir)
                .map(|b| format!("{}: {}", t("Free", "Liberi"), format_bytes(b)))
                .unwrap_or_default();
        let status_bar = row![
            text(format!(
                "{}: {}/s",
                t("Speed", "Velocità"),
                format_bytes(self.total_speed_bps)
            ))
            .size(13),
            text(t("Limit:", "Limite:")).size(13),
            pick_list(
                SPEED_PRESETS,
                Some(current_preset),
                Message::SpeedPresetSelected,
            )
            .padding([3, 8]),
            text(free_label)
                .size(12)
                .color(Color::from_rgb(0.6, 0.72, 0.76)),
            Space::with_width(Length::Fill),
            text(t("After queue:", "A fine coda:"))
                .size(12)
                .color(Color::from_rgb(0.7, 0.75, 0.82)),
            pick_list(
                POST_QUEUE_CHOICES,
                Some(post_choice),
                Message::PostQueueChoiceSelected
            )
            .padding([3, 8]),
        ]
        .spacing(8)
        .align_y(Alignment::Center);

        body = body.push(horizontal_rule(1)).push(status_bar);

        container(body)
            .width(Length::Fill)
            .height(Length::Fill)
            .padding(14)
            .into()
    }

    fn view_downloads_tab(&self) -> Element<'_, Message> {
        let mut list_col = column![].spacing(8);
        if !self.downloads.is_empty() {
            list_col = list_col.push(
                row![
                    Space::with_width(Length::Fill),
                    button(text(t("Resume all", "Riprendi tutti")).size(12))
                        .on_press(Message::ResumeAll)
                        .padding([5, 12])
                        .style(button::secondary),
                    button(text(t("Pause all", "Pausa a tutti")).size(12))
                        .on_press(Message::PauseAll)
                        .padding([5, 12])
                        .style(button::secondary),
                ]
                .spacing(8),
            );
        }
        if self.downloads.iter().any(|d| d.privacy != PrivacyMode::Off) {
            let (note, label, action) = if !self.can_reveal_names() {
                (
                    t(
                        "Private downloads: names hidden, Vault closed",
                        "Download privati: nomi nascosti, Vault chiuso",
                    ),
                    t("Open the Vault", "Apri il Vault"),
                    Message::SelectTab(Screen::Vault),
                )
            } else if self.privacy_reveal_names {
                (
                    t(
                        "Private downloads: names visible",
                        "Download privati: nomi visibili",
                    ),
                    t("Hide names", "Nascondi nomi"),
                    Message::PrivacyToggleReveal,
                )
            } else {
                (
                    t(
                        "Private downloads: names hidden",
                        "Download privati: nomi nascosti",
                    ),
                    t("Show names", "Mostra nomi"),
                    Message::PrivacyToggleReveal,
                )
            };
            let pbar = row![
                text(note).size(12).color(Color::from_rgb(0.45, 0.9, 0.7)),
                Space::with_width(Length::Fill),
                button(text(label).size(11))
                    .on_press(action)
                    .padding([4, 9]),
            ]
            .spacing(8)
            .align_y(Alignment::Center);
            list_col = list_col.push(
                container(pbar)
                    .padding([6, 10])
                    .width(Length::Fill)
                    .style(card_style),
            );
        }
        let err_count = self
            .downloads
            .iter()
            .filter(|d| d.status == DownloadStatus::Error)
            .count();
        if err_count > 0 {
            list_col = list_col.push(
                row![
                    text(format!(
                        "{} {}",
                        err_count,
                        t("failed download(s)", "download in errore")
                    ))
                    .size(13)
                    .color(Color::from_rgb(1.0, 0.62, 0.52)),
                    Space::with_width(Length::Fill),
                    button(text(t("Retry all errors", "Riprova tutti gli errori")).size(12))
                        .on_press(Message::RetryErrors)
                        .padding([5, 12]),
                ]
                .align_y(Alignment::Center),
            );
        }

        if self.downloads.is_empty() && self.session_completed.is_empty() {
            list_col = list_col.push(
                container(
                    column![
                        text(t("No active or partial downloads", "Nessun download attivo o parziale")).size(18),
                        text(t("Click '+ Link' to paste one or more links, or download from the browser.", "Clicca '+ Link' per incollare uno o più link, oppure scarica dal browser."))
                            .size(13)
                            .color(Color::from_rgb(0.65, 0.68, 0.74)),
                    ]
                    .spacing(6)
                    .align_x(Alignment::Center),
                )
                .width(Length::Fill)
                .padding(40)
                .center_x(Length::Fill),
            );
        } else {
            for dl in &self.downloads {
                list_col = list_col.push(self.view_download_card(dl));
            }

            if !self.session_completed.is_empty() {
                list_col = list_col.push(
                    row![
                        text(t(
                            "Completed in this session (list not saved to disk)",
                            "Completati in questa sessione (non salvati su disco)"
                        ))
                        .size(13)
                        .color(Color::from_rgb(0.6, 0.85, 0.7)),
                        Space::with_width(Length::Fill),
                        button(text(t("Clear list", "Pulisci lista")).size(12))
                            .on_press(Message::ClearSessionCompleted)
                            .padding([4, 10]),
                    ]
                    .align_y(Alignment::Center),
                );
                for item in &self.session_completed {
                    let check_badge = if item.checksum_verified == Some(true) {
                        "  •  ✓ Checksum OK"
                    } else {
                        ""
                    };
                    list_col = list_col.push(
                        container(
                            row![
                                column![
                                    text(&item.filename).size(14),
                                    text(format!(
                                        "{}{}  •  {}",
                                        format_bytes(item.total_bytes),
                                        check_badge,
                                        item.dest_path.display()
                                    ))
                                    .size(12)
                                    .color(Color::from_rgb(0.65, 0.7, 0.75)),
                                ]
                                .spacing(2),
                                Space::with_width(Length::Fill),
                                button(text(t("Open folder", "Apri cartella")).size(12))
                                    .on_press(Message::OpenFolder(item.dest_path.clone()))
                                    .padding([5, 10]),
                            ]
                            .align_y(Alignment::Center)
                            .spacing(10),
                        )
                        .padding(10)
                        .width(Length::Fill)
                        .style(card_style),
                    );
                }
            }
        }

        scrollable(list_col).height(Length::Fill).into()
    }

    /// Progress of the analysis of several links.
    fn view_analysis(&self) -> Option<Element<'_, Message>> {
        if !self.is_analyzing() && self.links_pages == 0 && self.probing == 0 {
            return None;
        }
        let mut col = column![].spacing(8);
        if self.probing > 0 {
            col = col.push(text(t("Analyzing...", "Analisi in corso...")).size(13));
        }
        if self.is_analyzing() {
            col = col.push(
                row![
                    text(format!(
                        "{} {} / {}",
                        t("Analyzing:", "Analisi:"),
                        self.links_done,
                        self.links_total
                    ))
                    .size(13),
                    progress_bar(0.0..=self.links_total as f32, self.links_done as f32).height(8),
                    button(text(t("Stop", "Interrompi")).size(12))
                        .on_press(Message::LinksStop)
                        .padding([5, 10])
                        .style(button::secondary),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }

        if self.links_pages > 0 {
            col = col.push(
                text(format!(
                    "{}: {}",
                    t(
                        "Links to plain web pages, left out",
                        "Link a semplici pagine web, lasciati fuori"
                    ),
                    self.links_pages
                ))
                .size(12)
                .color(Color::from_rgb(0.65, 0.68, 0.74)),
            );
        }
        Some(col.into())
    }

    fn view_links_tab(&self) -> Element<'_, Message> {
        let col = column![
            row![
                text_input(
                    t(
                        "Paste one or more links, a playlist or a channel...",
                        "Incolla uno o più link, una playlist o un canale..."
                    ),
                    &self.links_input
                )
                .id(LINKS_INPUT_ID)
                .on_input(Message::LinksInputChanged)
                .on_submit(Message::LinksAnalyze)
                .padding(7),
                button(text(t("Analyze", "Analizza")).size(14))
                    .on_press(Message::LinksAnalyze)
                    .padding([7, 14]),
                button(text(t("Follow", "Segui")).size(13))
                    .on_press(Message::FollowFromLinks)
                    .padding([7, 12])
                    .style(button::secondary),
                button(text(t("Import .txt", "Importa .txt")).size(13))
                    .on_press(Message::LinksImportTxt)
                    .padding([7, 12])
                    .style(button::secondary),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
        ]
        .spacing(8)
        .push_maybe(self.view_analysis());

        let list = match &self.active_confirm {
            Some(draft) => self.view_confirmations(draft),
            None => container(
                text(t(
                    "What you add here, or send from the browser, waits for your confirmation before downloading.",
                    "Quello che aggiungi qui, o mandi dal browser, aspetta la tua conferma prima di essere scaricato.",
                ))
                .size(13)
                .color(Color::from_rgb(0.65, 0.68, 0.74)),
            )
            .padding(30)
            .center_x(Length::Fill)
            .into(),
        };
        col.push(list).height(Length::Fill).into()
    }

    fn view_follows_tab(&self) -> Element<'_, Message> {
        let muted = Color::from_rgb(0.65, 0.68, 0.74);
        let submit = if self.follow_busy {
            button(text(t("Checking...", "Controllo...")).size(14)).padding([7, 14])
        } else {
            button(text(t("Follow", "Segui")).size(14))
                .on_press(Message::FollowSubmit)
                .padding([7, 14])
        };
        let cancel = (!self.follow_url.is_empty()).then(|| {
            button(text(t("Cancel", "Annulla")).size(14))
                .on_press(Message::FollowCancel)
                .padding([7, 14])
                .style(button::secondary)
        });
        let mut col = column![
            row![
                text_input(
                    t("Address of a channel, a playlist or a file...", "Indirizzo di un canale, di una playlist o di un file..."),
                    &self.follow_url
                )
                .on_input(Message::FollowUrlChanged)
                .on_submit(Message::FollowSubmit)
                .padding(7),
                text(t("every", "ogni")).size(13),
                pick_list(
                    INTERVALS,
                    Some(self.follow_interval),
                    Message::FollowIntervalChanged
                )
                .padding([5, 8]),
                submit,
            ]
            .push_maybe(cancel)
            .spacing(8)
            .align_y(Alignment::Center),
            row![
                text(t("Destination:", "Destinazione:")).size(13),
                column![text_input("", &self.follow_dest)
                    .on_input(Message::FollowDestChanged)
                    .padding(6)].spacing(3).push_maybe(self.folder_note(&self.follow_dest)),
                button(text(t("Browse...", "Sfoglia...")).size(13))
                    .on_press(Message::BrowseFolder(FolderPickTarget::FollowDest))
                    .padding([6, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
            media_choices(
                self.follow_media_mode,
                &self.follow_quality,
                &self.follow_format,
                self.follow_sub_lang,
                MediaMessages {
                    modes: MEDIA_MODES_AND_GALLERY,
                    mode: Message::FollowMediaModeChanged,
                    quality: Message::FollowQualityChanged,
                    format: Message::FollowFormatChanged,
                    sub_lang: Message::FollowSubLangChanged,
                },
            ),
            checkbox(
                t("Download news right away (otherwise they stay paused and you only get a notice)", "Scarica subito le novità (altrimenti restano in pausa e ricevi solo un avviso)"),
                self.follow_auto
            )
            .size(16)
            .text_size(13)
            .on_toggle(Message::FollowAutoToggled),
            horizontal_rule(1),
        ]
        .spacing(8);

        if self.follow_media_mode == MediaModeChoice::Gallery && is_tumblr(&self.follow_url) {
            col = col.push(
                checkbox(self.originals_label(), self.follow_originals)
                    .size(16)
                    .text_size(13)
                    .on_toggle(Message::FollowOriginalsToggled),
            );
        }

        let mut list = column![].spacing(8);
        if self.follows.is_empty() {
            list = list.push(
                container(
                    column![
                        text(t("You are not following anything yet", "Non segui ancora nulla"))
                            .size(18),
                        text(t("What is already there is not downloaded: only news from now on.", "Quello che c'è già non viene scaricato: solo le novità da adesso in poi."))
                        .size(13)
                        .color(muted),
                    ]
                    .spacing(6)
                    .align_x(Alignment::Center),
                )
                .padding(30)
                .center_x(Length::Fill),
            );
        }
        for f in &self.follows {
            let is_private = self.settings.privacy_for([f.url.as_str()]) != PrivacyMode::Off;
            let hide = is_private && !self.privacy_reveal_names;
            list = list.push(self.view_follow_card(f, hide));
        }
        col = col.push(scrollable(list).height(Length::Fill));
        col.into()
    }

    fn view_follow_card<'a>(&'a self, f: &'a Follow, hide: bool) -> Element<'a, Message> {
        let id = f.id;
        let interval = IntervalChoice(f.interval_minutes);
        let (auto, paused) = (f.auto_download, f.paused);
        let kind = match f.kind {
            FollowKind::Media if f.is_gallery() => t("blog or gallery", "blog o galleria"),
            FollowKind::Media => t("channel or playlist", "canale o playlist"),
            FollowKind::File => "file",
        };
        let when = match f.minutes_since_check() {
            _ if paused => t("paused", "in pausa").to_string(),
            None => t("checking", "controllo in corso").to_string(),
            Some(minutes) => match minutes {
                0 => t("checked just now", "controllato ora").to_string(),
                1..=59 => format!(
                    "{} {minutes} min {}",
                    t("checked", "controllato"),
                    t("ago", "fa")
                ),
                _ => format!(
                    "{} {} h {}",
                    t("checked", "controllato"),
                    minutes / 60,
                    t("ago", "fa")
                ),
            },
        };
        let title = if hide {
            t("Followed link", "Link seguito")
        } else {
            f.title.as_str()
        };
        let small = |label: &'a str, message: Message| {
            button(text(label).size(12))
                .on_press(message)
                .padding([5, 10])
                .style(button::secondary)
        };
        let mut info = column![
            text(title).size(15),
            text(format!("{kind}  •  {when}  •  {}", f.dest_dir.display()))
                .size(12)
                .color(Color::from_rgb(0.65, 0.7, 0.75)),
        ]
        .spacing(3);
        if let Some(e) = &f.last_error {
            info = info.push(
                text(format!(
                    "{}: {e}",
                    t("Last check failed", "Ultimo controllo fallito")
                ))
                .size(12)
                .color(Color::from_rgb(1.0, 0.62, 0.52)),
            );
        }
        let controls = row![
            text(t("every", "ogni")).size(12),
            pick_list(INTERVALS, Some(interval), move |i| Message::FollowUpdate(
                id, i, auto, paused
            ))
            .text_size(12)
            .padding([3, 8]),
            checkbox(t("Download right away", "Scarica subito"), auto)
                .size(15)
                .text_size(12)
                .on_toggle(move |v| Message::FollowUpdate(id, interval, v, paused)),
            Space::with_width(Length::Fill),
            small(t("Check now", "Controlla ora"), Message::FollowCheck(id)),
            small(
                if paused {
                    t("Resume", "Riprendi")
                } else {
                    t("Pause", "Pausa")
                },
                Message::FollowUpdate(id, interval, auto, !paused),
            ),
            small(
                t("Unfollow", "Smetti di seguire"),
                Message::FollowRemove(id),
            ),
        ]
        .spacing(8)
        .align_y(Alignment::Center);
        container(column![info, controls].spacing(8))
            .padding(10)
            .width(Length::Fill)
            .style(card_style)
            .into()
    }

    fn originals_label(&self) -> &'static str {
        t(
            "Original posts only, without those republished from other blogs",
            "Solo i post originali, senza quelli ripubblicati da altri blog",
        )
    }

    fn view_vault_tab(&self) -> Element<'_, Message> {
        let mut col = column![].spacing(10);

        // Session unlock/lock bar
        if !self.privacy_unlocked {
            let mut unlock_row = row![
                text("Master Passphrase:").size(13),
                text_input(
                    t(
                        "Enter the passphrase or load a .txt file...",
                        "Inserisci passphrase o carica file .txt..."
                    ),
                    &self.privacy_passphrase_input
                )
                .secure(true)
                .on_input(Message::PrivacyPassphraseChanged)
                .on_submit(Message::PrivacyUnlockSession)
                .padding(6),
                button(text(t("Load key file...", "Carica file chiave...")).size(12))
                    .on_press(Message::PrivacyPickKeyfile(KeyfileTarget::MainPassphrase))
                    .padding([6, 10]),
                button(text(t("Open the Vault", "Apri il Vault")).size(13))
                    .on_press(Message::PrivacyUnlockSession)
                    .padding([6, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center);

            if self.settings.privacy.master_salt.is_none() {
                unlock_row = row![
                    text(t("No Master Passphrase configured. Open Settings → Privacy to set one.", "Nessuna Master Passphrase configurata. Apri Impostazioni → Privacy per attivarla."))
                        .size(13)
                        .color(Color::from_rgb(0.75, 0.78, 0.85)),
                    Space::with_width(Length::Fill),
                    button(text(t("Open Privacy", "Apri Privacy")).size(12))
                        .on_press(Message::OpenPrivacySettings)
                        .padding([5, 10]),
                ]
                .spacing(8)
                .align_y(Alignment::Center);
            }

            col = col.push(
                container(unlock_row)
                    .padding(10)
                    .width(Length::Fill)
                    .style(card_style),
            );
        } else {
            let master_count = self
                .vault_items
                .iter()
                .filter(|v| !v.uses_file_password)
                .count();
            let mut bar = row![
                text(t(
                    "Vault open: its files can be unlocked without typing the passphrase",
                    "Vault aperto: puoi sbloccare i suoi file senza scrivere la passphrase"
                ))
                .size(13)
                .color(Color::from_rgb(0.45, 0.9, 0.7)),
                Space::with_width(Length::Fill),
            ]
            .spacing(8)
            .align_y(Alignment::Center);

            if master_count > 0 {
                bar = bar.push(
                    button(
                        text(tr!(
                            "Unlock all ({master_count})",
                            "Sblocca tutti ({master_count})"
                        ))
                        .size(12),
                    )
                    .on_press(Message::VaultUnlockAll)
                    .padding([6, 12]),
                );
            }
            if master_count > 0 {
                bar = bar.push(
                    button(text(t("Close the Vault", "Chiudi il Vault")).size(12))
                        .on_press(Message::PrivacyLockSession)
                        .padding([6, 12]),
                );
            }

            col = col.push(
                container(bar)
                    .padding(10)
                    .width(Length::Fill)
                    .style(card_style),
            );
        }

        let mut list_col = column![].spacing(8);
        if self.vault_items.is_empty() {
            list_col = list_col.push(
                container(
                    column![
                        text(t("The Vault is empty", "Il Vault è vuoto")).size(16),
                        text(t("Files downloaded in mode A2 (Name Vault) or B (Total Privacy) stay here until you unlock them.", "I file scaricati in modalità A2 (Vault Nomi) o B (Total Privacy) appariranno qui finché non li sblocchi."))
                            .size(12)
                            .color(Color::from_rgb(0.65, 0.68, 0.75)),
                    ]
                    .spacing(6)
                    .align_x(Alignment::Center),
                )
                .padding(36)
                .center_x(Length::Fill),
            );
        } else {
            for item in &self.vault_items {
                let id = item.id;
                let badge = if item.content_encrypted {
                    t("[AES-256 ENCRYPTED]", "[CIFRATO AES-256]")
                } else {
                    t("[ANONYMOUS NAME]", "[NOME ANONIMO]")
                };
                let key_badge = if item.uses_file_password {
                    t("[Dedicated password]", "[Password dedicata]")
                } else {
                    "[Master]"
                };
                let title = match &item.decrypted_name {
                    Some(real) => format!("{}  →  {}", item.vault_filename, real),
                    None => item.vault_filename.clone(),
                };

                let mut actions = row![].spacing(6).align_y(Alignment::Center);
                if item.uses_file_password && !item.is_missing {
                    let pw_val = self
                        .vault_item_passwords
                        .get(&id)
                        .map(String::as_str)
                        .unwrap_or("");
                    actions = actions.push(
                        text_input(t("File password...", "Password file..."), pw_val)
                            .secure(true)
                            .on_input(move |s| Message::VaultItemPasswordChanged(id, s))
                            .on_submit(Message::VaultUnlockItem(id))
                            .width(Length::Fixed(160.0))
                            .padding(5),
                    );
                }
                let (label, action) = if item.is_missing {
                    (
                        t("Locate file...", "Trova il file..."),
                        Message::VaultLocate(id),
                    )
                } else {
                    (
                        t("Unlock and restore", "Sblocca e ripristina"),
                        Message::VaultUnlockItem(id),
                    )
                };
                actions = actions
                    .push(
                        button(text(label).size(12))
                            .on_press(action)
                            .padding([5, 10]),
                    )
                    .push(
                        button(text(t("Delete", "Elimina")).size(12))
                            .on_press(Message::VaultDeleteItem(id))
                            .padding([5, 10]),
                    );

                list_col = list_col.push(
                    container(
                        column![
                            row![
                                text(badge).size(11).color(if item.content_encrypted {
                                    Color::from_rgb(0.95, 0.65, 0.45)
                                } else {
                                    Color::from_rgb(0.55, 0.82, 1.0)
                                }),
                                text(key_badge)
                                    .size(11)
                                    .color(Color::from_rgb(0.7, 0.75, 0.82)),
                                text(title).size(14),
                                Space::with_width(Length::Fill),
                                actions,
                            ]
                            .spacing(8)
                            .align_y(Alignment::Center),
                            text(tr!(
                                "{}  •  Folder: {}",
                                "{}  •  Cartella: {}",
                                format_bytes(item.size_bytes),
                                item.dest_dir.display()
                            ))
                            .size(11)
                            .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(5)
                        .push_maybe(item.is_missing.then(|| {
                            text(t(
                                "⚠ Not in its folder: the disk is not connected, or the file was moved.",
                                "⚠ Non è nella sua cartella: il disco non è collegato, o il file è stato spostato.",
                            ))
                            .size(12)
                            .color(Color::from_rgb(1.0, 0.68, 0.45))
                        })),
                    )
                    .padding(10)
                    .width(Length::Fill)
                    .style(card_style),
                );
            }
        }

        col = col.push(scrollable(list_col).height(Length::Fill));
        col.height(Length::Fill).into()
    }

    /// The confirmation being edited, and below it all the others that wait.
    fn view_confirmations<'a>(&'a self, draft: &'a ConfirmDraft) -> Element<'a, Message> {
        let mut col = column![self.view_confirm_dialog(draft)].spacing(8);
        if !self.confirm_queue.is_empty() {
            let is_filtered = !self.confirm_filter.trim().is_empty();
            let shown: Vec<&ConfirmDraft> = self
                .confirm_queue
                .iter()
                .filter(|d| d.matches(&self.confirm_filter))
                .collect();
            // Without a filter, the open one is included
            let total = shown.len() + usize::from(!is_filtered);
            let action = |label: String, message: Message| {
                button(text(label).size(12))
                    .on_press(message)
                    .padding([5, 10])
            };
            col = col.push(
                row![
                    text(format!(
                        "{} ({})",
                        t("Other downloads to confirm", "Altri download da confermare"),
                        self.confirm_queue.len()
                    ))
                    .size(14),
                    Space::with_width(Length::Fill),
                    action(
                        format!(
                            "{} ({total})",
                            if is_filtered {
                                t("Download these", "Scarica questi")
                            } else {
                                t("Download all", "Scarica tutti")
                            }
                        ),
                        Message::ConfirmAll(BulkAction::Download)
                    ),
                    action(
                        t("Add paused", "Aggiungi in pausa").into(),
                        Message::ConfirmAll(BulkAction::AddPaused)
                    )
                    .style(button::secondary),
                    action(
                        format!(
                            "{} ({total})",
                            if is_filtered {
                                t("Cancel these", "Annulla questi")
                            } else {
                                t("Cancel all", "Annulla tutti")
                            }
                        ),
                        Message::ConfirmAll(BulkAction::Cancel)
                    )
                    .style(button::secondary),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
            let mut tools = row![
                text_input(
                    t(
                        "Filter by name or address...",
                        "Filtra per nome o indirizzo..."
                    ),
                    &self.confirm_filter
                )
                .on_input(Message::ConfirmFilterChanged)
                .size(13)
                .padding(5)
            ]
            .spacing(8)
            .align_y(Alignment::Center);
            if draft.has_quality() && self.confirm_queue.iter().any(ConfirmDraft::has_quality) {
                tools = tools.push(
                    action(
                        t("Same quality for all", "Stessa qualità per tutti").into(),
                        Message::ConfirmShareQuality,
                    )
                    .style(button::secondary),
                );
            }
            tools = tools.push(
                action(
                    t("Same folder for all", "Stessa cartella per tutti").into(),
                    Message::ConfirmShareFolder,
                )
                .style(button::secondary),
            );
            tools = tools.push(
                checkbox(t("Number (001…)", "Numera (001…)"), self.confirm_numbered)
                    .on_toggle(Message::ConfirmNumberedToggled)
                    .size(16)
                    .text_size(12),
            );
            col = col.push(tools);
            for d in shown {
                let size = d.probe.as_ref().and_then(|p| p.total_size);
                let kind = match size {
                    Some(size) => format_bytes(size),
                    None if d.is_media => match d.duration_secs {
                        Some(secs) => format!("Video / Audio  •  {}", format_duration(secs)),
                        None => "Video / Audio".into(),
                    },
                    None => t("Unknown size", "Dimensione sconosciuta").into(),
                };
                let privacy = match d.privacy(&self.settings) {
                    PrivacyMode::Off => String::new(),
                    mode => format!("  •  {}", FilePrivacy(mode)),
                };
                col = col.push(
                    container(
                        row![
                            column![
                                text(&d.filename).size(14),
                                text(format!("{kind}  •  {}{privacy}", d.dest_dir))
                                    .size(11)
                                    .color(Color::from_rgb(0.65, 0.7, 0.75)),
                            ]
                            .spacing(2)
                            .push_maybe(self.folder_note(&d.dest_dir))
                            .width(Length::Fill),
                            action(
                                t("Download", "Scarica").into(),
                                Message::ConfirmStartQueued(d.key)
                            ),
                            action(
                                t("Edit", "Modifica").into(),
                                Message::ConfirmOpenQueued(d.key)
                            )
                            .style(button::secondary),
                            action(
                                t("Cancel", "Annulla").into(),
                                Message::ConfirmCancelQueued(d.key)
                            )
                            .style(button::secondary),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .padding(8)
                    .width(Length::Fill)
                    .style(card_style),
                );
            }
        }
        scrollable(col.padding(iced::Padding::ZERO.right(14)))
            .height(Length::Fill)
            .into()
    }

    fn view_confirm_dialog<'a>(&'a self, draft: &'a ConfirmDraft) -> Element<'a, Message> {
        let is_gallery = draft.is_media && draft.media_mode == MediaModeChoice::Gallery;
        let mut content = column![
            text(if is_gallery {
                t(
                    "Download a blog or a gallery",
                    "Scarica un blog o una galleria",
                )
            } else if draft.is_media {
                t(
                    "Confirm Video / Audio Download",
                    "Conferma Download Video / Audio",
                )
            } else {
                t("Confirm Download", "Conferma Download")
            })
            .size(17),
            text(truncate_url(&draft.url, 88))
                .size(12)
                .color(Color::from_rgb(0.6, 0.75, 0.95)),
        ]
        .spacing(10);

        if draft.is_media {
            if is_gallery && !self.has_gallery_dl {
                content = content.push(
                    text(t("⚠ gallery-dl is required. Install it on CachyOS: sudo pacman -S gallery-dl", "⚠ Serve gallery-dl. Installalo su CachyOS: sudo pacman -S gallery-dl"))
                    .size(12)
                    .color(Color::from_rgb(1.0, 0.68, 0.45)),
                );
            }
            let is_file = draft.plain_file().is_some();
            if !is_gallery && !is_file && (!self.has_ytdlp || !self.has_ffmpeg) {
                let missing = match (self.has_ytdlp, self.has_ffmpeg) {
                    (false, false) => "yt-dlp & ffmpeg",
                    (false, true) => "yt-dlp",
                    (true, false) => "ffmpeg",
                    (true, true) => "",
                };
                content = content.push(
                    text(tr!(
                        "⚠ {} not found. Install it on CachyOS: sudo pacman -S yt-dlp ffmpeg",
                        "⚠ {} non trovato. Installalo su CachyOS: sudo pacman -S yt-dlp ffmpeg",
                        missing
                    ))
                    .size(12)
                    .color(Color::from_rgb(1.0, 0.68, 0.45)),
                );
            }
            let mut info_parts = Vec::new();
            if let Some(mp) = &draft.media_probe {
                if let Some(up) = &mp.uploader {
                    info_parts.push(up.clone());
                }
                if let Some(dur) = mp.duration_secs {
                    info_parts.push(tr!("Length: {}", "Durata: {}", format_duration(dur)));
                }
                if !mp.available_heights.is_empty() {
                    let max_h = mp.available_heights[0];
                    info_parts.push(tr!("Highest found: {max_h}p", "Max rilevata: {max_h}p"));
                }
                if mp.is_playlist {
                    info_parts.push(tr!(
                        "Playlist ({} items)",
                        "Playlist ({} elementi)",
                        mp.entries.len()
                    ));
                }
            } else if is_gallery {
                info_parts.push(
                    t("Every image and video, in a folder named after the blog. Files already there are skipped.", "Tutte le immagini e i video, in una cartella con il nome del blog. I file già presenti vengono saltati.")
                        .into(),
                );
            } else if is_file {
                info_parts.push(t("Video or audio file", "File video o audio").into());
                if let Some(size) = draft.probe.as_ref().and_then(|p| p.total_size) {
                    info_parts.push(format_bytes(size));
                }
                info_parts.push(
                    t(
                        "Can be watched while downloading",
                        "Si può guardare mentre scarica",
                    )
                    .into(),
                );
            } else {
                info_parts.push(
                    t(
                        "Media stream detected (yt-dlp + ffmpeg)",
                        "Stream media rilevato (yt-dlp + ffmpeg)",
                    )
                    .into(),
                );
            }

            content = content.push(
                text(info_parts.join("  •  "))
                    .size(13)
                    .color(Color::from_rgb(0.55, 0.9, 0.75)),
            );

            let formats: Vec<String> = if draft.media_mode.is_video() {
                VIDEO_FORMATS.iter().map(|s| s.to_string()).collect()
            } else {
                AUDIO_FORMATS.iter().map(|s| s.to_string()).collect()
            };

            let mut media_row = row![
                text(t("Mode:", "Modalità:"))
                    .size(13)
                    .width(Length::Fixed(105.0)),
                pick_list(
                    MEDIA_MODES_AND_GALLERY,
                    Some(draft.media_mode),
                    Message::ConfirmMediaModeChanged
                )
                .padding([5, 10]),
            ]
            .spacing(8)
            .align_y(Alignment::Center);

            if draft.media_mode.is_video() {
                media_row = media_row.push(
                    pick_list(
                        draft.quality_options.as_slice(),
                        Some(draft.quality.clone()),
                        Message::ConfirmQualityChanged,
                    )
                    .padding([5, 10]),
                );
            }

            if draft.media_mode.needs_format() {
                media_row = media_row.push(
                    pick_list(
                        formats,
                        Some(draft.format.clone()),
                        Message::ConfirmFormatChanged,
                    )
                    .padding([5, 10]),
                );
            }

            if draft.media_mode.has_subtitles() {
                media_row = media_row.push(
                    pick_list(
                        SUB_LANG_PRESETS,
                        Some(draft.sub_lang),
                        Message::ConfirmSubLangChanged,
                    )
                    .padding([5, 10]),
                );
            }

            content = content.push(media_row);
            if is_tumblr(&draft.url) && is_gallery {
                content = content.push(
                    checkbox(self.originals_label(), draft.originals_only)
                        .on_toggle(Message::ConfirmOriginalsToggled),
                );
            }
        }
        if draft.is_media && !is_gallery {
            content = content.push(
                row![
                    checkbox(
                        t("Metadata + Cover", "Metadati + Copertina"),
                        draft.embed_metadata
                    )
                    .on_toggle(Message::ConfirmEmbedMetadataToggled),
                    checkbox("SponsorBlock", draft.sponsorblock_remove)
                        .on_toggle(Message::ConfirmSponsorBlockToggled),
                    checkbox(
                        t("Date prefix (YYYY-MM-DD)", "Prefisso data (YYYY-MM-DD)"),
                        draft.prefix_upload_date
                    )
                    .on_toggle(Message::ConfirmPrefixDateToggled),
                    Space::with_width(Length::Fixed(8.0)),
                    text("Clip:").size(13),
                    text_input("01:30-03:45", &draft.clip_range)
                        .on_input(Message::ConfirmClipRangeChanged)
                        .width(Length::Fixed(115.0))
                        .padding(5),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        } else if !draft.is_media {
            let size_info = match draft.probe.as_ref().and_then(|p| p.total_size) {
                Some(sz) => format_bytes(sz),
                None => t("Unknown size", "Dimensione sconosciuta").into(),
            };
            let resume_badge = match draft.probe.as_ref().map(|p| p.supports_ranges) {
                Some(true) => t(
                    "Resume: supported (several connections)",
                    "Resume: Supportato (multi-connessione)",
                ),
                Some(false) => t(
                    "Resume: not declared by the server",
                    "Resume: Non dichiarato dal server",
                ),
                None => t("Resume: checked at start", "Resume: In verifica all'avvio"),
            };
            content = content.push(
                text(format!("{size_info}  •  {resume_badge}"))
                    .size(13)
                    .color(Color::from_rgb(0.55, 0.9, 0.75)),
            );
        }

        if !is_gallery {
            content = content.push(
                row![
                    text(t("File name:", "Nome file:"))
                        .size(13)
                        .width(Length::Fixed(105.0)),
                    text_input("nome_file.ext", &draft.filename)
                        .on_input(Message::ConfirmFilenameChanged)
                        .padding(6),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }
        content = content.push(
            row![
                text(t("Destination:", "Destinazione:"))
                    .size(13)
                    .width(Length::Fixed(105.0)),
                column![
                    text_input("/home/user/Downloads", &draft.dest_dir)
                        .on_input(Message::ConfirmDestChanged)
                        .padding(6)
                ]
                .spacing(3)
                .push_maybe(self.folder_note(&draft.dest_dir)),
                button(text(t("Browse...", "Sfoglia...")).size(13))
                    .on_press(Message::BrowseFolder(FolderPickTarget::ConfirmDest))
                    .padding([6, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
        );

        if !draft.is_media {
            content = content.push(
                row![
                    text("Checksum:").size(13).width(Length::Fixed(105.0)),
                    text_input(
                        t("Optional (SHA256 or MD5)", "Opzionale (SHA256 o MD5)"),
                        &draft.checksum
                    )
                    .on_input(Message::ConfirmChecksumChanged)
                    .padding(6),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }

        let privacy = draft.privacy(&self.settings);
        if self.uses_privacy() {
            let mut choice = row![
                text("Privacy:").size(13).width(Length::Fixed(105.0)),
                pick_list(
                    self.file_privacy_choices(is_gallery),
                    Some(FilePrivacy(privacy)),
                    Message::ConfirmPrivacySelected
                )
                .padding([5, 10]),
            ]
            .spacing(8)
            .align_y(Alignment::Center);
            let is_new = privacy != self.settings.privacy_for(draft.addresses());
            if let Some(site) = draft.site().filter(|_| is_new) {
                choice = choice.push(
                    button(text(tr!("Always for {site}", "Sempre per {site}")).size(12))
                        .on_press(Message::ConfirmPrivacyForSite)
                        .padding([6, 12]),
                );
            }
            content = content.push(choice);
        }
        if privacy == PrivacyMode::VaultEncrypted {
            content = content.push(
                row![
                    text(t("File password:", "Password file:"))
                        .size(13)
                        .width(Length::Fixed(105.0)),
                    text_input(
                        t(
                            "Optional (empty = use the Master Passphrase)",
                            "Opzionale (vuoto = usa Master Passphrase)"
                        ),
                        &draft.file_password
                    )
                    .secure(true)
                    .on_input(Message::ConfirmFilePasswordChanged)
                    .padding(6),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }

        let mut btn_row = row![
            button(text(t("Download now", "Scarica ora")).size(14))
                .on_press(Message::ConfirmSubmit {
                    start_immediately: true
                })
                .padding([7, 16]),
            button(text(t("Add paused", "Aggiungi in pausa")).size(14))
                .on_press(Message::ConfirmSubmit {
                    start_immediately: false
                })
                .padding([7, 14]),
        ]
        .spacing(8);

        if draft
            .media_probe
            .as_ref()
            .is_some_and(|m| m.is_playlist && !m.entries.is_empty())
        {
            btn_row = btn_row.push(
                button(text(t("Choose the single videos", "Scegli i singoli video")).size(13))
                    .on_press(Message::ConfirmExpandPlaylist)
                    .padding([7, 12]),
            );
        }

        btn_row = btn_row.push(Space::with_width(Length::Fill)).push(
            button(text(t("Cancel", "Annulla")).size(14))
                .on_press(Message::ConfirmCancel)
                .padding([7, 14]),
        );

        content = content.push(btn_row);

        container(content.padding(4))
            .padding(12)
            .width(Length::Fill)
            .style(modal_style)
            .into()
    }

    fn view_update_link_panel<'a>(&'a self, draft: &'a UpdateLinkDraft) -> Element<'a, Message> {
        container(
            column![
                text(tr!(
                    "Update the expired link for: {}",
                    "Aggiorna link scaduto per: {}",
                    draft.filename
                ))
                .size(15),
                text(t(
                    "What was already downloaded in the .part file is kept.",
                    "I byte già scaricati nel file .part verranno mantenuti."
                ))
                .size(12)
                .color(Color::from_rgb(0.65, 0.85, 0.7)),
                row![
                    text_input(
                        t(
                            "Paste the new valid URL...",
                            "Incolla il nuovo URL valido..."
                        ),
                        &draft.new_url
                    )
                    .on_input(Message::UpdateLinkInputChanged)
                    .on_submit(Message::SubmitUpdateLink)
                    .padding(7),
                    button(text(t("Update and Resume", "Aggiorna e Riprendi")).size(14))
                        .on_press(Message::SubmitUpdateLink)
                        .padding([7, 14]),
                    button(text(t("Cancel", "Annulla")).size(14))
                        .on_press(Message::CloseUpdateLinkModal)
                        .padding([7, 12]),
                ]
                .spacing(8),
            ]
            .spacing(8),
        )
        .padding(14)
        .width(Length::Fill)
        .style(modal_style)
        .into()
    }

    fn view_settings_panel(&self) -> Element<'_, Message> {
        let header = row![
            text(t("Settings", "Impostazioni")).size(16),
            Space::with_width(Length::Fixed(16.0)),
            button(
                text(if self.settings_tab == SettingsTab::Folders {
                    t("• Folders", "• Cartelle")
                } else {
                    t("Folders", "Cartelle")
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Folders))
            .padding([5, 12]),
            button(
                text(if self.settings_tab == SettingsTab::Network {
                    t("• Download & Network", "• Download & Rete")
                } else {
                    t("Download & Network", "Download & Rete")
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Network))
            .padding([5, 12]),
            button(
                text(if self.settings_tab == SettingsTab::Debrid {
                    "• Debrid"
                } else {
                    "Debrid"
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Debrid))
            .padding([5, 12]),
            button(
                text(if self.settings_tab == SettingsTab::Privacy {
                    "• Privacy"
                } else {
                    "Privacy"
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Privacy))
            .padding([5, 12]),
            button(
                text(if self.settings_tab == SettingsTab::Appearance {
                    t("• Appearance", "• Aspetto")
                } else {
                    t("Appearance", "Aspetto")
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Appearance))
            .padding([5, 12]),
            button(
                text(if self.settings_tab == SettingsTab::Mcp {
                    "• AI / MCP"
                } else {
                    "AI / MCP"
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Mcp))
            .padding([5, 12]),
            Space::with_width(Length::Fill),
            button(text("×").size(14))
                .on_press(Message::CloseSettings)
                .padding([4, 10]),
        ]
        .spacing(6)
        .align_y(Alignment::Center);

        let mut tab_body = column![].spacing(9);

        match self.settings_tab {
            SettingsTab::Folders => {
                tab_body = tab_body
                    .push(
                        row![
                            text(t(".part folder:", "Cartella .part:")).size(13).width(Length::Fixed(190.0)),
                            column![text_input("", &self.settings_partials_input)
                                .on_input(Message::SettingsPartialsChanged)
                                .padding(6)].spacing(3).push_maybe(self.folder_note(&self.settings_partials_input)),
                            button(text(t("Browse...", "Sfoglia...")).size(13))
                                .on_press(Message::BrowseFolder(FolderPickTarget::SettingsPartials))
                                .padding([6, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text(t("General folder (Catch-All):", "Cartella generica (Catch-All):"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            column![text_input("", &self.settings_default_dest_input)
                                .on_input(Message::SettingsDefaultDestChanged)
                                .padding(6)].spacing(3).push_maybe(self.folder_note(&self.settings_default_dest_input)),
                            button(text(t("Browse...", "Sfoglia...")).size(13))
                                .on_press(Message::BrowseFolder(
                                    FolderPickTarget::SettingsDefaultDest
                                ))
                                .padding([6, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        text(t("Folders for each file type (leave empty to use the Catch-All folder):", "Cartelle specifiche per tipologia (lascia vuoto per usare la cartella Catch-All):"))
                            .size(12)
                            .color(Color::from_rgb(0.65, 0.72, 0.8)),
                    );

                for (idx, (name, exts, dest)) in self.settings_category_inputs.iter().enumerate() {
                    tab_body = tab_body.push(
                        row![
                            column![
                                text(category_label(name)).size(13),
                                text(exts).size(10).color(Color::from_rgb(0.55, 0.6, 0.68)),
                            ]
                            .width(Length::Fixed(190.0)),
                            column![
                                text_input(
                                    t("Use the Catch-All folder", "Usa cartella Catch-All"),
                                    dest
                                )
                                .on_input(move |s| Message::SettingsCategoryDestChanged(idx, s))
                                .padding(5)
                            ]
                            .spacing(3)
                            .push_maybe(self.folder_note(dest)),
                            button(text(t("Browse...", "Sfoglia...")).size(12))
                                .on_press(Message::BrowseFolder(
                                    FolderPickTarget::SettingsCategory(idx)
                                ))
                                .padding([5, 10]),
                            button(text("×").size(12))
                                .on_press(Message::SettingsCategoryClear(idx))
                                .padding([5, 9]),
                        ]
                        .spacing(6)
                        .align_y(Alignment::Center),
                    );
                }

                tab_body = tab_body.push(
                    row![
                        text(t("If file exists:", "Se il file esiste già:"))
                            .size(13)
                            .width(Length::Fixed(190.0)),
                        pick_list(
                            CONFLICT_CHOICES,
                            Some(self.settings_conflict),
                            Message::SettingsConflictSelected
                        )
                        .padding([5, 10]),
                    ]
                    .spacing(8)
                    .align_y(Alignment::Center),
                );
            }
            SettingsTab::Network => {
                let browsers: Vec<String> = COOKIE_BROWSERS.iter().map(|s| s.to_string()).collect();
                tab_body = tab_body
                    .push(
                        checkbox(
                            t("Verify files automatically when the site publishes a checksum", "Verifica automaticamente i file se il sito pubblica un checksum"),
                            self.settings.auto_verify_checksum,
                        )
                        .size(15)
                        .on_toggle(Message::AutoVerifyToggled),
                    )
                    .push(self.view_network_rules())
                    .push(
                        row![
                            text(t("Max concurrent:", "Download simultanei:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input("3", &self.settings_max_concurrent_input)
                                .on_input(Message::SettingsMaxConcurrentChanged)
                                .width(Length::Fixed(80.0))
                                .padding(6),
                            text("(1–16)")
                                .size(12)
                                .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text(t("Connections per file:", "Connessioni per file:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input("6", &self.settings_conns_input)
                                .on_input(Message::SettingsConnsChanged)
                                .width(Length::Fixed(80.0))
                                .padding(6),
                            text(t("(parallel parts with work-stealing, 1–16)", "(chunk paralleli con work-stealing, 1–16)"))
                                .size(12)
                                .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text(t("HTTP / SOCKS5 proxy:", "Proxy HTTP / SOCKS5:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input(
                                t("e.g. http://127.0.0.1:8080 (empty = direct connection)", "es. http://127.0.0.1:8080 (vuoto = connessione diretta)"),
                                &self.settings_proxy_input
                            )
                            .on_input(Message::SettingsProxyChanged)
                            .padding(6),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text(t("Browser cookies (yt-dlp):", "Cookie browser (yt-dlp):"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            pick_list(
                                browsers,
                                Some(self.settings_cookies_browser.clone()),
                                Message::SettingsCookiesBrowserSelected
                            )
                            .padding([5, 10]),
                            text(t("(login / age-restricted videos)", "(video privati / limite d'età)"))
                            .size(12)
                            .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            checkbox(
                                t("Hourly scheduler (active window):", "Scheduler orario (fascia attiva):"),
                                self.settings_sched_enabled
                            )
                            .on_toggle(Message::SettingsScheduleEnabledToggled),
                            text(t("From", "Dalle")).size(12),
                            text_input("1", &self.settings_sched_start)
                                .on_input(Message::SettingsScheduleStartChanged)
                                .width(Length::Fixed(48.0))
                                .padding(4),
                            text(t("to", "alle")).size(12),
                            text_input("7", &self.settings_sched_end)
                                .on_input(Message::SettingsScheduleEndChanged)
                                .width(Length::Fixed(48.0))
                                .padding(4),
                            text("(0–23)")
                                .size(11)
                                .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(6)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        checkbox(
                            t("Pause downloads outside window (otherwise lift speed limit inside window)", "Metti in pausa fuori dalla fascia (altrimenti rimuove il limite velocità nella fascia)"),
                            self.settings_sched_pause_outside,
                        )
                        .on_toggle(Message::SettingsSchedulePauseOutsideToggled),
                    )
                    .push(
                        checkbox(
                            t("Clipboard monitor (add copied URLs to the links to confirm — also toggleable from systray)", "Monitoraggio appunti (aggiunge i link copiati a quelli da confermare — commutabile anche dalla systray)"),
                            self.clipboard_watch,
                        )
                        .on_toggle(|_| Message::ToggleClipboardWatch),
                    );
            }
            SettingsTab::Debrid => {
                tab_body = tab_body
                    .push(
                        text(t("Automatically unlocks filehoster links (Rapidgator, 1fichier, Mega, MediaFire, Nitroflare, Turbobit, etc.) at full speed with resume.", "Sblocca automaticamente i link dei filehoster (Rapidgator, 1fichier, Mega, MediaFire, Nitroflare, Turbobit, ecc.) a piena banda e con resume."))
                        .size(12)
                        .color(Color::from_rgb(0.65, 0.72, 0.8)),
                    )
                    .push(
                        row![
                            text(t("Debrid provider:", "Provider Debrid:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            pick_list(
                                DEBRID_CHOICES,
                                Some(self.settings_debrid_provider),
                                Message::SettingsDebridProviderSelected
                            )
                            .padding([5, 10]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    );

                if self.settings_debrid_provider != DebridChoice::None {
                    tab_body = tab_body.push(
                        row![
                            text("API Key / Token:")
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input(
                                t("Paste the API key...", "Incolla API Key..."),
                                &self.settings_debrid_api_key
                            )
                            .on_input(Message::SettingsDebridApiKeyChanged)
                            .secure(true)
                            .padding(6),
                            button(text("Test").size(13))
                                .on_press(Message::TestDebridConnection)
                                .padding([6, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    );
                    if self.settings_debrid_provider == DebridChoice::Custom {
                        let methods: Vec<String> =
                            HTTP_METHODS.iter().map(|s| s.to_string()).collect();
                        tab_body = tab_body
                            .push(
                                row![
                                    text("Endpoint URL:").size(13).width(Length::Fixed(190.0)),
                                    text_input(
                                        "https://api.esempio.com/unlock?key={key}&link={url}",
                                        &self.settings_debrid_endpoint
                                    )
                                    .on_input(Message::SettingsDebridEndpointChanged)
                                    .padding(5),
                                    pick_list(
                                        methods,
                                        Some(self.settings_debrid_method.clone()),
                                        Message::SettingsDebridMethodSelected
                                    )
                                    .padding([5, 8]),
                                ]
                                .spacing(6)
                                .align_y(Alignment::Center),
                            )
                            .push(
                                row![
                                    text("Header Auth:").size(13).width(Length::Fixed(190.0)),
                                    text_input(
                                        t(
                                            "Optional, e.g. Authorization: Bearer {key}",
                                            "Opzionale, es. Authorization: Bearer {key}"
                                        ),
                                        &self.settings_debrid_auth_header
                                    )
                                    .on_input(Message::SettingsDebridAuthHeaderChanged)
                                    .padding(5),
                                ]
                                .spacing(6)
                                .align_y(Alignment::Center),
                            )
                            .push(
                                row![
                                    text(t("JSON link field:", "Campo JSON link:"))
                                        .size(13)
                                        .width(Length::Fixed(190.0)),
                                    text_input(
                                        t(
                                            "Optional (auto), e.g. data.link or download",
                                            "Opzionale (auto), es. data.link o download"
                                        ),
                                        &self.settings_debrid_json_path
                                    )
                                    .on_input(Message::SettingsDebridJsonPathChanged)
                                    .padding(5),
                                ]
                                .spacing(6)
                                .align_y(Alignment::Center),
                            );
                    }
                    if let Some(status) = &self.debrid_test_status {
                        tab_body = tab_body.push(text(status).size(12).color(
                            if status.starts_with('✓') {
                                Color::from_rgb(0.45, 0.9, 0.68)
                            } else {
                                Color::from_rgb(1.0, 0.6, 0.52)
                            },
                        ));
                    }
                }
            }
            SettingsTab::Privacy => {
                let has_master = self.settings.privacy.master_salt.is_some();
                let current_mode_str =
                    PrivacyChoice::from_core(self.settings.privacy.mode).to_string();
                let session_str = if !has_master {
                    t("no Master Passphrase", "nessuna Master Passphrase")
                } else if self.privacy_unlocked {
                    t("open", "aperto")
                } else {
                    t("closed", "chiuso")
                };

                tab_body = tab_body
                    .push(
                        text(tr!(
                            "Current state: {}  •  Vault: {}  •  Items in the Vault: {}",
                            "Stato attuale: {}  •  Vault: {}  •  Elementi nel Vault: {}",
                            current_mode_str,
                            session_str,
                            self.vault_items.len()
                        ))
                        .size(13)
                        .color(Color::from_rgb(0.55, 0.88, 0.78)),
                    )
                    .push(
                        row![
                            text(t("For all the files:", "Per tutti i file:"))
                                .size(13)
                                .width(Length::Fixed(160.0)),
                            pick_list(
                                PRIVACY_CHOICES,
                                Some(self.settings_privacy_mode),
                                Message::PrivacyModeSelected
                            )
                            .padding([5, 10]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text(if has_master {
                                "Master Passphrase:"
                            } else {
                                t("Set Master:", "Imposta Master:")
                            })
                            .size(13)
                            .width(Length::Fixed(160.0)),
                            text_input(
                                if has_master {
                                    t(
                                        "Enter the Master Passphrase to confirm...",
                                        "Inserisci Master Passphrase per confermare...",
                                    )
                                } else {
                                    t(
                                        "Choose a new Master Passphrase...",
                                        "Scegli una nuova Master Passphrase...",
                                    )
                                },
                                &self.privacy_passphrase_input
                            )
                            .secure(true)
                            .on_input(Message::PrivacyPassphraseChanged)
                            .on_submit(Message::PrivacyApplyMode)
                            .padding(6),
                            button(text(t("Load key file...", "Carica file chiave...")).size(12))
                                .on_press(Message::PrivacyPickKeyfile(
                                    KeyfileTarget::MainPassphrase
                                ))
                                .padding([6, 10]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    );

                if !has_master {
                    tab_body = tab_body.push(
                        row![
                            text(t("Confirm Master:", "Conferma Master:"))
                                .size(13)
                                .width(Length::Fixed(160.0)),
                            text_input(
                                t(
                                    "Repeat the Master Passphrase to confirm...",
                                    "Ripeti la Master Passphrase per conferma..."
                                ),
                                &self.privacy_passphrase_confirm_input
                            )
                            .secure(true)
                            .on_input(Message::PrivacyPassphraseConfirmChanged)
                            .on_submit(Message::PrivacyApplyMode)
                            .padding(6),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    );
                }

                let mut action_row = row![
                    button(text(t("Apply", "Applica")).size(13))
                        .on_press(Message::PrivacyApplyMode)
                        .padding([6, 14]),
                ]
                .spacing(8)
                .align_y(Alignment::Center);

                if has_master {
                    if self.privacy_unlocked {
                        action_row = action_row.push(
                            button(text(t("Close the Vault", "Chiudi il Vault")).size(12))
                                .on_press(Message::PrivacyLockSession)
                                .padding([6, 12]),
                        );
                    } else {
                        action_row = action_row.push(
                            button(text(t("Open the Vault", "Apri il Vault")).size(12))
                                .on_press(Message::PrivacyUnlockSession)
                                .padding([6, 12]),
                        );
                    }
                    action_row = action_row
                        .push(
                            button(
                                text(if self.privacy_show_change_master {
                                    t("Close Master change", "Chiudi cambio Master")
                                } else {
                                    t("Change Master", "Cambia Master")
                                })
                                .size(12),
                            )
                            .on_press(Message::PrivacyToggleChangeMaster)
                            .padding([6, 12]),
                        )
                        .push(
                            button(text(t("Delete Master", "Elimina Master")).size(12))
                                .on_press(Message::PrivacyRequestResetMaster)
                                .padding([6, 12]),
                        );
                }
                tab_body = tab_body.push(action_row).push(self.view_privacy_sites());

                if has_master {
                    tab_body = tab_body.push(
                        row![
                            text(t("Automatic lock:", "Blocco automatico:"))
                                .size(13)
                                .width(Length::Fixed(160.0)),
                            pick_list(
                                AUTO_LOCK_PRESETS,
                                Some(AutoLockPreset(self.settings.vault_auto_lock_minutes)),
                                Message::VaultAutoLockSelected
                            )
                            .padding([5, 10]),
                            checkbox(
                                t(
                                    "Also when you lock the screen",
                                    "Anche quando blocchi lo schermo"
                                ),
                                self.settings.vault_lock_with_screen
                            )
                            .size(15)
                            .on_toggle(Message::VaultLockWithScreenToggled),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    );
                }

                if has_master && self.privacy_pending_reset {
                    let master_vault_count = self
                        .vault_items
                        .iter()
                        .filter(|v| !v.uses_file_password)
                        .count();
                    let reset_msg = if master_vault_count > 0 {
                        tr!(
                            "Warning: there are {master_vault_count} files in the Vault protected with the Master. Deleting the Master first unlocks and restores them all, and turns Privacy off.",
                            "Attenzione: ci sono {master_vault_count} file nel Vault protetti con la Master. Eliminando la Master verranno prima sbloccati e ripristinati tutti, e la Privacy verrà disattivata."
                        )
                    } else {
                        t("Do you really want to delete the Master Passphrase? Privacy mode is turned off, and you can set a new one from scratch later.", "Confermi di voler eliminare la Master Passphrase? La modalità Privacy verrà disattivata e potrai impostarne una nuova da zero in futuro.").into()
                    };
                    tab_body = tab_body.push(
                        container(
                            column![
                                text(reset_msg)
                                    .size(12)
                                    .color(Color::from_rgb(1.0, 0.65, 0.52)),
                                row![
                                    button(
                                        text(if master_vault_count > 0 {
                                            t(
                                                "Unlock the Vault and delete the Master",
                                                "Sblocca Vault ed elimina Master",
                                            )
                                        } else {
                                            t(
                                                "Confirm: delete the Master",
                                                "Conferma elimina Master",
                                            )
                                        })
                                        .size(12),
                                    )
                                    .on_press(Message::PrivacyConfirmResetMaster {
                                        unlock_all: master_vault_count > 0
                                    })
                                    .padding([6, 12]),
                                    button(text(t("Cancel", "Annulla")).size(12))
                                        .on_press(Message::PrivacyCancelResetMaster)
                                        .padding([6, 10]),
                                ]
                                .spacing(8),
                            ]
                            .spacing(8),
                        )
                        .padding(10)
                        .width(Length::Fill)
                        .style(card_style),
                    );
                }

                if has_master && self.privacy_show_change_master {
                    tab_body = tab_body.push(
                        container(
                            column![
                                text(t("Change the Master Passphrase (all the Vault files protected with it are re-encrypted automatically):", "Cambia Master Passphrase (tutti i file nel Vault protetti con Master verranno ri-cifrati automaticamente):"))
                                    .size(12)
                                    .color(Color::from_rgb(0.75, 0.85, 0.95)),
                                row![
                                    text(t("Current passphrase:", "Passphrase attuale:"))
                                        .size(12)
                                        .width(Length::Fixed(150.0)),
                                    text_input(t("Current Master...", "Master attuale..."), &self.privacy_change_current_input)
                                        .secure(true)
                                        .on_input(Message::PrivacyChangeCurrentChanged)
                                        .padding(6),
                                    button(text(t("Load key file...", "Carica file chiave...")).size(11))
                                        .on_press(Message::PrivacyPickKeyfile(KeyfileTarget::ChangeCurrent))
                                        .padding([5, 9]),
                                ]
                                .spacing(8)
                                .align_y(Alignment::Center),
                                row![
                                    text(t("New passphrase:", "Nuova passphrase:"))
                                        .size(12)
                                        .width(Length::Fixed(150.0)),
                                    text_input(t("New Master...", "Nuova Master..."), &self.privacy_change_new_input)
                                        .secure(true)
                                        .on_input(Message::PrivacyChangeNewChanged)
                                        .padding(6),
                                    button(text(t("Load key file...", "Carica file chiave...")).size(11))
                                        .on_press(Message::PrivacyPickKeyfile(KeyfileTarget::ChangeNew))
                                        .padding([5, 9]),
                                ]
                                .spacing(8)
                                .align_y(Alignment::Center),
                                row![
                                    text(t("Confirm new:", "Conferma nuova:"))
                                        .size(12)
                                        .width(Length::Fixed(150.0)),
                                    text_input(t("Repeat the new Master...", "Ripeti nuova Master..."), &self.privacy_change_confirm_input)
                                        .secure(true)
                                        .on_input(Message::PrivacyChangeConfirmChanged)
                                        .on_submit(Message::PrivacySubmitChangeMaster)
                                        .padding(6),
                                ]
                                .spacing(8)
                                .align_y(Alignment::Center),
                                row![
                                    button(text(t("Save the new Master Passphrase", "Salva nuova Master Passphrase")).size(12))
                                        .on_press(Message::PrivacySubmitChangeMaster)
                                        .padding([6, 12]),
                                    button(text(t("Cancel", "Annulla")).size(12))
                                        .on_press(Message::PrivacyToggleChangeMaster)
                                        .padding([6, 10]),
                                ]
                                .spacing(8),
                            ]
                            .spacing(8),
                        )
                        .padding(10)
                        .width(Length::Fill)
                        .style(card_style),
                    );
                }

                if self.privacy_pending_disable {
                    tab_body = tab_body.push(
                        container(
                            column![
                                text(tr!("There are {} locked items in the Vault. What should happen to them when Privacy mode is turned off?", "Ci sono {} elementi bloccati nel Vault. Come vuoi procedere disattivando la modalità Privacy?",
                                    self.vault_items.len()
                                ))
                                .size(13)
                                .color(Color::from_rgb(1.0, 0.78, 0.45)),
                                row![
                                    button(text(t("Unlock and restore everything (with the Master)", "Sblocca e ripristina tutto (con Master)")).size(12))
                                        .on_press(Message::PrivacyConfirmDisable { unlock_all: true })
                                        .padding([6, 12]),
                                    button(text(t("Keep them locked", "Conserva i Vault bloccati")).size(12))
                                        .on_press(Message::PrivacyConfirmDisable { unlock_all: false })
                                        .padding([6, 12]),
                                    button(text(t("Cancel", "Annulla")).size(12))
                                        .on_press(Message::PrivacyCancelDisable)
                                        .padding([6, 10]),
                                ]
                                .spacing(8),
                            ]
                            .spacing(8),
                        )
                        .padding(10)
                        .width(Length::Fill)
                        .style(card_style),
                    );
                }

                tab_body = tab_body.push(
                    text(
                        t("• A1 (Discreet): hides the names in the interface and in notifications; the real name is back once finished.\n\
                         • A2 (Name Vault): finished files stay anonymous (ca_*.dat) until you unlock them in the Vault tab.\n\
                         • B (Total Privacy): also encrypts the content with AES-256-GCM (.cachyvault), using the Master Passphrase (or a .txt file) or a dedicated password for each file.\n\
                         • Security: the passphrase is never saved to disk; the key only stays in RAM until you close the Vault or quit.",
"• A1 (Discreto): maschera nomi in UI e notifiche KDE; ripristina il nome reale al completamento.\n\
                         • A2 (Vault Nomi): i file completati restano anonimi (ca_*.dat) finché non li sblocchi dal tab Vault.\n\
                         • B (Total Privacy): cifra anche il contenuto in streaming AES-256-GCM (.cachyvault), con Master Passphrase (o file .txt) oppure password dedicata per singolo file.\n\
                         • Sicurezza: la passphrase non viene mai salvata su disco; la chiave resta solo in RAM finché non chiudi il Vault o esci.")
                    )
                    .size(11)
                    .color(Color::from_rgb(0.62, 0.68, 0.76)),
                );
            }
            SettingsTab::Appearance => {
                tab_body = tab_body
                    .push(
                        row![
                            text(t("Language:", "Lingua:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            pick_list(
                                LANGUAGE_CHOICES,
                                Some(self.settings_language),
                                Message::SettingsLanguageSelected
                            )
                            .padding([5, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text(t("Interface theme:", "Tema interfaccia:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            pick_list(
                                THEME_CHOICES,
                                Some(self.settings_theme),
                                Message::SettingsThemeSelected
                            )
                            .padding([5, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        text(t("Privacy: CatchyAll stores zero history for completed or cancelled downloads (partials and queued only).", "Privacy: CatchyAll non salva la cronologia dei download completati o annullati (solo parziali e in coda)."))
                        .size(12)
                        .color(Color::from_rgb(0.6, 0.65, 0.72)),
                    )
                    .push(
                        text(t("Lifecycle: no boot autostart. Closing with X minimizes to KDE tray; 'Quit' also stops the daemon.", "Avvio: nessun autostart al boot. Chiudere con X riduce nella tray KDE; 'Esci' arresta anche il daemon."))
                        .size(12)
                        .color(Color::from_rgb(0.6, 0.65, 0.72)),
                    )
                    .push(
                        text(tr!("Diagnostics: yt-dlp ({})  •  ffmpeg ({})  •  {}", "Diagnostica: yt-dlp ({})  •  ffmpeg ({})  •  {}",
                            self.ytdlp_version_label,
                            self.ffmpeg_version_label,
                            if catchyall_core::sandbox::is_available() {
                                t("sandbox active", "isolamento attivo")
                            } else {
                                t("no sandbox support in this kernel", "isolamento non disponibile in questo kernel")
                            }
                        ))
                        .size(12)
                        .color(Color::from_rgb(0.55, 0.85, 0.75)),
                    );
            }
            SettingsTab::Mcp => {
                let snippet = mcp_config_snippet();
                tab_body = tab_body
                    .push(
                        text(t("Native AI bridge via Model Context Protocol (MCP stdio — 0 MB RAM when idle).", "Ponte AI nativo via Model Context Protocol (MCP stdio — 0 MB di RAM a riposo)."))
                        .size(13),
                    )
                    .push(
                        text(t("Paste this configuration into your AI client (Antigravity, Claude Desktop, Cursor, Gemini CLI, Claude Code):", "Incolla questa configurazione nel tuo client AI (Antigravity, Claude Desktop, Cursor, Gemini CLI, Claude Code):"))
                        .size(12)
                        .color(Color::from_rgb(0.65, 0.72, 0.8)),
                    )
                    .push(
                        container(text(snippet).size(12))
                            .padding(10)
                            .width(Length::Fill)
                            .style(card_style),
                    )
                    .push(
                        row![
                            button(
                                text(t("Copy JSON configuration", "Copia configurazione JSON"))
                                .size(13)
                            )
                            .on_press(Message::CopyMcpConfig)
                            .padding([6, 14]),
                            text(t("Exposed tools: list_downloads, add_download, grab_links, pause/resume/cancel, set_speed_limit", "Tool esposti: list_downloads, add_download, grab_links, pause/resume/cancel, set_speed_limit"))
                            .size(11)
                            .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(10)
                        .align_y(Alignment::Center),
                    );
            }
        }

        let footer = row![
            Space::with_width(Length::Fill),
            button(text(t("Cancel", "Annulla")).size(13))
                .on_press(Message::CloseSettings)
                .padding([7, 14]),
            button(text(t("Save settings", "Salva impostazioni")).size(13))
                .on_press(Message::SaveSettings)
                .padding([7, 16]),
        ]
        .spacing(8)
        .align_y(Alignment::Center);

        let panel = column![
            header,
            horizontal_rule(1),
            scrollable(tab_body.padding([4, 10])).height(Length::Fill),
            horizontal_rule(1),
            footer
        ]
        .spacing(10)
        .height(Length::Fill);

        container(panel)
            .padding(14)
            .width(Length::Fill)
            .height(Length::Fill)
            .style(modal_style)
            .into()
    }

    fn view_download_card<'a>(&'a self, dl: &'a DownloadSnapshot) -> Element<'a, Message> {
        let pct = match dl.total_size {
            Some(total) if total > 0 => (dl.downloaded_bytes as f32 / total as f32).clamp(0.0, 1.0),
            _ => 0.0,
        };

        let status_label = match dl.status {
            DownloadStatus::Queued => t("Queued", "In coda"),
            DownloadStatus::Probing => t("Checking...", "Verifica..."),
            DownloadStatus::Downloading => t("Downloading", "In scaricamento"),
            DownloadStatus::Paused => t("Paused", "In pausa"),
            DownloadStatus::Finalizing => t("Finishing / merging...", "Finalizzazione / merge..."),
            DownloadStatus::Completed => t("Completed", "Completato"),
            DownloadStatus::Error => t("Error", "Errore"),
            DownloadStatus::LinkExpired => t("Link expired", "Link scaduto"),
            DownloadStatus::WaitingVault => t("Waiting for the vault", "In attesa del vault"),
            DownloadStatus::WaitingDisk => t("Waiting for the disk", "In attesa del disco"),
            DownloadStatus::WaitingNetwork => t("Waiting for the network", "In attesa della rete"),
        };

        let size_str = match dl.total_size {
            Some(total) => format!(
                "{} / {} ({:.1}%)",
                format_bytes(dl.downloaded_bytes),
                format_bytes(total),
                pct * 100.0
            ),
            None => format_bytes(dl.downloaded_bytes),
        };
        let size_str = match dl.files {
            Some(n) => tr!("{n} files  •  {size_str}", "{n} file  •  {size_str}"),
            None => size_str,
        };

        let speed_eta = if dl.status == DownloadStatus::Downloading {
            let eta = dl
                .eta_secs
                .map(format_duration)
                .unwrap_or_else(|| "--".into());
            if dl.files.is_some() {
                format!("{}/s  •  gallery-dl", format_bytes(dl.speed_bps))
            } else if dl.kind == DownloadKind::Media {
                format!(
                    "{}/s  •  ETA {}  •  yt-dlp",
                    format_bytes(dl.speed_bps),
                    eta
                )
            } else {
                format!(
                    "{}/s  •  ETA {}  •  {} conn{}",
                    format_bytes(dl.speed_bps),
                    eta,
                    dl.active_chunks.max(1),
                    match dl.servers {
                        0 | 1 => String::new(),
                        n => tr!(" / {n} servers", " / {n} server"),
                    }
                )
            }
        } else {
            status_label.to_string()
        };

        let mut actions = row![].spacing(6);
        if matches!(dl.status, DownloadStatus::Queued | DownloadStatus::Paused) {
            actions = actions
                .push(
                    button(text("↑").size(12))
                        .on_press(Message::ChangePriority(dl.id, 1))
                        .padding([5, 8]),
                )
                .push(
                    button(text("↓").size(12))
                        .on_press(Message::ChangePriority(dl.id, -1))
                        .padding([5, 8]),
                );
        }
        match dl.status {
            DownloadStatus::Downloading | DownloadStatus::Queued | DownloadStatus::Probing => {
                actions = actions.push(
                    button(text(t("Pause", "Pausa")).size(12))
                        .on_press(Message::PauseDownload(dl.id))
                        .padding([5, 10]),
                );
                if let Some(mount) = &dl.vault_mount {
                    actions = actions.push(
                        button(
                            text(t("Pause and free the vault", "Pausa e libera il vault")).size(12),
                        )
                        .on_press(Message::ReleaseVault(mount.clone()))
                        .padding([5, 10]),
                    );
                }
            }
            DownloadStatus::Paused
            | DownloadStatus::Error
            | DownloadStatus::WaitingVault
            | DownloadStatus::WaitingDisk
            | DownloadStatus::WaitingNetwork => {
                let label = if dl.checksum_failed {
                    t("Download again", "Scarica di nuovo")
                } else {
                    t("Resume", "Riprendi")
                };
                actions = actions.push(
                    button(text(label).size(12))
                        .on_press(Message::ResumeDownload(dl.id))
                        .padding([5, 10]),
                );
                if dl.checksum_failed {
                    actions = actions.push(
                        button(text(t("Keep anyway", "Tieni comunque")).size(12))
                            .on_press(Message::KeepDespiteChecksum(dl.id))
                            .padding([5, 10]),
                    );
                }
            }
            DownloadStatus::LinkExpired => {
                actions = actions.push(
                    button(text(t("Update link", "Aggiorna link")).size(12))
                        .on_press(Message::OpenUpdateLinkModal(dl.id, dl.filename.clone()))
                        .padding([5, 10]),
                );
            }
            _ => {}
        }

        let is_masked = dl.privacy != PrivacyMode::Off && !self.privacy_reveal_names;
        if dl.kind == DownloadKind::Http
            && dl.vault_mount.is_none()
            && !is_masked
            && !dl.checksum_failed
            && matches!(
                dl.status,
                DownloadStatus::Downloading | DownloadStatus::Paused
            )
            && catchyall_core::watch::is_playable(&dl.filename)
        {
            actions = actions.push(
                button(text(t("Watch", "Guarda")).size(12))
                    .on_press(Message::Watch(dl.id))
                    .padding([5, 10]),
            );
        }

        actions = actions
            .push(
                button(text(t("Copy URL", "Copia URL")).size(12))
                    .on_press(Message::CopyDownloadUrl(dl.url.clone()))
                    .padding([5, 9]),
            )
            .push(
                button(text(t("Cancel", "Annulla")).size(12))
                    .on_press(Message::CancelDownload(dl.id))
                    .padding([5, 10]),
            );

        let kind_tag = if dl.kind == DownloadKind::Media {
            "[MEDIA] "
        } else {
            ""
        };
        let prio_tag = if dl.priority != 0 {
            format!(" [P{:+}]", dl.priority)
        } else {
            String::new()
        };

        let display_filename = if is_masked {
            let short = &dl.id.to_string()[..6];
            tr!("Item #{short}", "Elemento #{short}")
        } else {
            dl.filename.clone()
        };
        let display_dest = if is_masked {
            t("[Protected]", "[Protetta]").to_string()
        } else {
            dl.dest_dir.display().to_string()
        };

        let mut card_col = column![
            row![
                text(format!("{kind_tag}{display_filename}{prio_tag}")).size(15),
                Space::with_width(Length::Fill),
                actions,
            ]
            .align_y(Alignment::Center),
            progress_bar(0.0..=1.0, pct).height(Length::Fixed(8.0)),
            row![
                text(size_str)
                    .size(12)
                    .color(Color::from_rgb(0.75, 0.78, 0.84)),
                Space::with_width(Length::Fill),
                text(speed_eta)
                    .size(12)
                    .color(Color::from_rgb(0.55, 0.85, 0.95)),
            ],
            text(tr!(
                "Destination: {display_dest}",
                "Destinazione: {display_dest}"
            ))
            .size(11)
            .color(Color::from_rgb(0.55, 0.58, 0.64)),
        ]
        .spacing(6);

        if let Some(err) = &dl.error_message {
            card_col = card_col.push(text(err).size(12).color(Color::from_rgb(1.0, 0.55, 0.5)));
        }

        if dl.file_password_missing {
            let id = dl.id;
            let pw_val = self
                .vault_item_passwords
                .get(&id)
                .map(String::as_str)
                .unwrap_or("");
            card_col = card_col.push(
                row![
                    text_input(
                        t(
                            "Dedicated file password...",
                            "Password dedicata del file..."
                        ),
                        pw_val
                    )
                    .secure(true)
                    .on_input(move |s| Message::VaultItemPasswordChanged(id, s))
                    .on_submit(Message::DownloadPasswordSubmit(id))
                    .width(Length::Fixed(240.0))
                    .padding(5),
                    button(text(t("Confirm and resume", "Conferma e riprendi")).size(12))
                        .on_press(Message::DownloadPasswordSubmit(id))
                        .padding([5, 10]),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }

        container(card_col)
            .padding(12)
            .width(Length::Fill)
            .style(card_style)
            .into()
    }

    /// From now on, the files of `site` get this mode.
    fn set_privacy_rule(&mut self, site: String, mode: PrivacyMode) -> Task<Message> {
        if mode.uses_vault() && self.settings.privacy.master_salt.is_none() {
            self.status_banner = Some(
                t(
                    "The Vault needs a Master Passphrase: set it in Settings → Privacy, then press Apply",
                    "Per il Vault serve una Master Passphrase: impostala in Impostazioni → Privacy e premi Applica",
                )
                .into(),
            );
            return Task::none();
        }
        let label = FilePrivacy(mode);
        let done = tr!(
            "New downloads from {site}: {label}",
            "Nuovi download da {site}: {label}"
        );
        self.settings.privacy_rules.retain(|r| r.site != site);
        self.settings
            .privacy_rules
            .push(catchyall_core::privacy::PrivacyRule { site, mode });
        self.privacy_site_input.clear();
        self.save_current_settings().map(move |saved| match saved {
            Message::IpcActionDone(result) => {
                Message::PrivacyActionDone(result.map(|()| Some(done.clone())))
            }
            other => other,
        })
    }

    /// Choices that can be made now: the Vault needs a Master and does not take whole galleries.
    fn file_privacy_choices(&self, is_gallery: bool) -> &'static [FilePrivacy] {
        if is_gallery || self.settings.privacy.master_salt.is_none() {
            &FILE_PRIVACY[..2]
        } else {
            FILE_PRIVACY
        }
    }

    /// Without a Master there is no passphrase to ask for before showing the names.
    fn can_reveal_names(&self) -> bool {
        self.privacy_unlocked || self.settings.privacy.master_salt.is_none()
    }

    fn uses_privacy(&self) -> bool {
        self.settings.privacy.mode != PrivacyMode::Off
            || self.settings.privacy.master_salt.is_some()
            || !self.settings.privacy_rules.is_empty()
    }

    fn save_current_settings(&self) -> Task<Message> {
        self.send_ipc(IpcRequest::UpdateSettings {
            settings: self.settings.clone(),
        })
    }

    fn vpn_auto_label(&self) -> String {
        t("Automatic", "Automatica").to_string()
    }

    /// Sites with a mode of their own, saved as soon as they are changed.
    fn view_privacy_sites(&self) -> Element<'_, Message> {
        let mut sites = column![
            text(t(
                "Only for some sites (for the others the choice above applies):",
                "Solo per alcuni siti (per gli altri vale la scelta qui sopra):"
            ))
            .size(13),
        ]
        .spacing(8);
        sites = sites.push(
            row![
                text_input("example.com", &self.privacy_site_input)
                    .on_input(Message::PrivacySiteChanged)
                    .on_submit(Message::PrivacySiteAdd)
                    .width(Length::Fixed(300.0))
                    .padding(6),
                pick_list(
                    FILE_PRIVACY,
                    Some(self.privacy_site_mode),
                    Message::PrivacySiteModeSelected
                )
                .width(Length::Fixed(260.0))
                .padding([5, 10]),
                button(text(t("Add", "Aggiungi")).size(12))
                    .on_press(Message::PrivacySiteAdd)
                    .padding([6, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
        );
        if self.settings.privacy.master_salt.is_none() {
            sites = sites.push(
                text(t(
                    "To use the Vault, first set the Master Passphrase above and press Apply.",
                    "Per usare il Vault, prima imposta la Master Passphrase qui sopra e premi Applica."
                ))
                .size(12)
                .color(Color::from_rgb(1.0, 0.78, 0.45)),
            );
        }
        for rule in &self.settings.privacy_rules {
            sites = sites.push(
                row![
                    text(&rule.site).size(13).width(Length::Fixed(300.0)),
                    text(FilePrivacy(rule.mode).to_string())
                        .size(13)
                        .width(Length::Fixed(260.0)),
                    button(text(t("Remove", "Rimuovi")).size(12))
                        .on_press(Message::PrivacySiteRemove(rule.site.clone()))
                        .padding([5, 10]),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }
        container(sites)
            .padding(10)
            .width(Length::Fill)
            .style(card_style)
            .into()
    }

    /// Network rules, saved as soon as they are changed.
    fn view_network_rules(&self) -> Element<'_, Message> {
        let mut rules = column![
            checkbox(
                t("Hold downloads while the connection is metered (hotspot, mobile data)", "Metti in attesa i download se la connessione è a consumo (hotspot, rete mobile)"),
                self.settings.pause_on_metered,
            )
            .size(15)
            .on_toggle(Message::PauseOnMeteredToggled),
            checkbox(
                t("Download only while a VPN is active", "Scarica solo con la VPN attiva"),
                self.settings.vpn_only,
            )
            .size(15)
            .on_toggle(Message::VpnOnlyToggled),
        ]
        .spacing(9);

        if self.settings.vpn_only {
            let auto = self.vpn_auto_label();
            let chosen = self.settings.vpn_interface.clone();
            let mut choices = vec![auto.clone()];
            choices.extend(catchyall_core::network::interface_names());
            if let Some(name) = &chosen
                && !choices.contains(name)
            {
                choices.push(name.clone());
            }
            let (status, color) = match catchyall_core::network::active_vpn(chosen.as_deref()) {
                Some(tunnel) => (
                    format!("{} {}", t("VPN active:", "VPN attiva:"), tunnel.interface),
                    Color::from_rgb(0.45, 0.9, 0.7),
                ),
                None => (
                    t(
                        "No active VPN: downloads are on hold",
                        "Nessuna VPN attiva: i download aspettano",
                    )
                    .to_string(),
                    Color::from_rgb(1.0, 0.72, 0.42),
                ),
            };
            rules = rules.push(
                row![
                    text(t("VPN interface:", "Interfaccia VPN:"))
                        .size(13)
                        .width(Length::Fixed(190.0)),
                    pick_list(
                        choices,
                        Some(chosen.unwrap_or(auto)),
                        Message::VpnInterfaceSelected
                    )
                    .padding([5, 10]),
                    text(status).size(12).color(color),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }
        rules.into()
    }

    /// Asks where to save a whole blog or gallery.
    fn confirm_gallery(&mut self, url: String) {
        self.has_gallery_dl = gallery::version().is_some();
        let url = gallery::gallery_url(&url).unwrap_or(url);
        let filename = gallery::gallery_name(&url);
        let dest_dir = catchyall_core::config::suggest_dest_dir(
            &filename,
            true,
            Some(MediaMode::Gallery),
            &self.settings,
        );
        self.confirm_now(ConfirmDraft {
            is_media: true,
            media_mode: MediaModeChoice::Gallery,
            ..ConfirmDraft::new(url, filename, dest_dir.to_string_lossy().into_owned())
        });
    }

    fn set_follow_url(&mut self, url: String) {
        if gallery::gallery_url(&url).is_some() {
            self.follow_media_mode = MediaModeChoice::Gallery;
        } else if self.follow_media_mode == MediaModeChoice::Gallery
            && catchyall_core::ytdlp::is_media_url(&url)
        {
            self.follow_media_mode = MediaModeChoice::VideoAudio;
            self.follow_format = "mp4".into();
        }
        self.follow_url = url;
    }

    /// The web page that sent a link, if it was not added by hand.
    fn page_of_origin(&self, order: usize) -> Option<&(std::ops::Range<usize>, GrabRequest)> {
        self.links_pages_of_origin
            .iter()
            .find(|(orders, _)| orders.contains(&order))
    }

    /// Adds what some links lead to, to the downloads to confirm.
    fn enqueue_grabbed(&mut self, items: Vec<GrabbedLink>, order: usize) {
        for item in items {
            let is_known = self
                .active_confirm
                .iter()
                .chain(&self.confirm_queue)
                .any(|d| d.url == item.url);
            if is_known {
                continue;
            }
            let mut dest_dir = catchyall_core::config::suggest_dest_dir(
                &item.filename,
                item.is_media,
                None,
                &self.settings,
            );
            if let Some(playlist) = item.playlist_title.filter(|p| !p.trim().is_empty()) {
                dest_dir.push(playlist);
            }
            let draft = ConfirmDraft {
                order: Some(order),
                duration_secs: item.duration_secs,
                headers: item.headers,
                probe: item.probe,
                is_media: item.is_media,
                quality_options: quality_presets(&item.available_heights),
                ..ConfirmDraft::new(
                    item.url,
                    item.filename,
                    dest_dir.to_string_lossy().into_owned(),
                )
            };
            let at = self
                .confirm_queue
                .iter()
                .position(|d| d.order.is_some_and(|o| o > order))
                .unwrap_or(self.confirm_queue.len());
            self.confirm_queue.insert(at, draft);
        }
        if self.active_confirm.is_none() {
            self.pop_next_confirmation();
        }
    }

    /// Gives a readable name to a video or audio file, with the help of the page it comes from.
    fn name_after_page(&self, item: &mut GrabbedLink, order: usize) {
        let Some((orders, page)) = self.page_of_origin(order) else {
            return;
        };
        let is_stream = catchyall_core::ytdlp::is_stream_url(&item.url);
        let (stem, ext) = match item.filename.rsplit_once('.') {
            Some((stem, ext)) if catchyall_core::watch::is_playable(&item.filename) => {
                (stem.to_string(), format!(".{ext}"))
            }
            _ if is_stream => (String::new(), String::new()),
            _ => {
                // A video of a known site whose title could not be read: the text of its link
                let address = catchyall_core::engine::filename_from_url(&item.url);
                let asked = page.urls.get(order - orders.start);
                let label = asked.and_then(|u| page.labels.get(u));
                if item.is_media
                    && (item.filename == address
                        || catchyall_core::names::is_placeholder(&item.filename))
                    && let Some(label) = label.filter(|l| !l.trim().is_empty())
                {
                    item.filename = catchyall_core::engine::filename_from_title(label);
                }
                return;
            }
        };
        let title = page.page_title.as_deref();
        let base = if page.titled && title.is_some_and(|t| !t.trim().is_empty()) {
            catchyall_core::engine::filename_from_title(title.unwrap_or_default())
        } else {
            // The address may have changed after a redirect
            let asked = page.urls.get(order - orders.start);
            let label = asked.and_then(|u| page.labels.get(u)).map(String::as_str);
            let url = asked.map_or(item.url.as_str(), String::as_str);
            catchyall_core::names::media_name(&stem, url, label, title)
        };
        if base.is_empty() {
            return;
        }
        // yt-dlp adds the extension by itself
        let ext = if item.is_media { String::new() } else { ext };
        let mut name = format!("{base}{ext}");
        let mut n = 2;
        while self
            .active_confirm
            .iter()
            .chain(&self.confirm_queue)
            .any(|d| d.filename == name)
        {
            name = format!("{base} ({n}){ext}");
            n += 1;
        }
        item.filename = name;
    }

    /// Analyses one link: more details than for many together.
    fn probe_link(&mut self, url: String) -> Task<Message> {
        self.probing += 1;
        let sock = self.paths.socket_path.clone();
        let asked = url.clone();
        Task::perform(
            async move {
                let request = IpcRequest::ProbeUrl {
                    url,
                    headers: DownloadHeaders::default(),
                };
                match send_request(&sock, &request).await {
                    Ok(IpcResponse::Probe { result }) => Ok(ManualProbeOutcome::Http(result)),
                    Ok(IpcResponse::MediaProbe { result }) => Ok(ManualProbeOutcome::Media(result)),
                    Ok(IpcResponse::Error { message }) => Err(message),
                    Ok(_) => Err(t(
                        "Unexpected reply from the daemon",
                        "Risposta inattesa dal daemon",
                    )
                    .into()),
                    Err(e) => Err(e.to_string()),
                }
            },
            move |result| Message::ManualProbeCompleted(asked.clone(), result),
        )
    }

    /// Adds links to the ones being analysed.
    fn analyze_links(&mut self, urls: Vec<String>) -> Task<Message> {
        let plain = |url| (url, DownloadHeaders::default());
        self.analyze_links_with(urls.into_iter().map(plain).collect(), None)
    }

    fn analyze_links_with(
        &mut self,
        links: Vec<(String, DownloadHeaders)>,
        page: Option<GrabRequest>,
    ) -> Task<Message> {
        if !self.is_analyzing() {
            (self.links_done, self.links_total) = (0, 0);
            self.links_pages = 0;
            self.links_pages_of_origin.clear();
        }
        self.links_total += links.len();
        if let Some(page) = page {
            let orders = self.links_next_order..self.links_next_order + links.len();
            self.links_pages_of_origin.push((orders, page));
        }
        for (url, headers) in links {
            self.links_queue
                .push_back((self.links_next_order, url, headers));
            self.links_next_order += 1;
        }
        self.analyze_next()
    }

    fn stop_analysis(&mut self) {
        self.links_batch += 1;
        self.links_queue.clear();
        self.links_running = 0;
    }

    fn is_analyzing(&self) -> bool {
        self.links_running > 0 || !self.links_queue.is_empty()
    }

    /// Keeps a few analyses going at once, one link each: results show up as they come.
    fn analyze_next(&mut self) -> Task<Message> {
        const PARALLEL: usize = 8;
        let mut tasks = Vec::new();
        while self.links_running < PARALLEL
            && let Some((order, url, headers)) = self.links_queue.pop_front()
        {
            self.links_running += 1;
            let sock = self.paths.socket_path.clone();
            let batch = self.links_batch;
            tasks.push(Task::perform(
                async move {
                    let request = IpcRequest::GrabLinks {
                        urls: vec![url],
                        headers,
                    };
                    match send_request(&sock, &request).await {
                        Ok(IpcResponse::Grabbed { items }) => Ok(items),
                        Ok(IpcResponse::Error { message }) => Err(message),
                        Ok(_) => Err(t(
                            "Unexpected reply from the daemon",
                            "Risposta inattesa dal daemon",
                        )
                        .into()),
                        Err(e) => Err(e.to_string()),
                    }
                },
                move |result| Message::LinksAnalyzed {
                    batch,
                    order,
                    result,
                },
            ));
        }
        Task::batch(tasks)
    }

    fn go_to(&mut self, screen: Screen) {
        if !self.screen.is_temporary() {
            self.return_to = self.screen;
        }
        if screen != Screen::UpdateLink {
            self.update_link_draft = None;
        }
        self.screen = screen;
    }

    fn go_back(&mut self) {
        self.screen = self.return_to;
    }

    /// Nothing left to confirm: shows the downloads just started.
    fn leave_if_all_confirmed(&mut self) {
        if self.active_confirm.is_none() && !self.is_analyzing() && self.probing == 0 {
            self.go_to(Screen::Downloads);
        }
    }

    /// Shows a confirmation the user has just asked for; the one that was open waits its turn.
    fn confirm_now(&mut self, draft: ConfirmDraft) {
        if let Some(open) = self.active_confirm.replace(draft) {
            self.confirm_queue.push_front(open);
        }
        self.go_to(Screen::Links);
    }

    /// Adds a download sent by the browser to those to confirm.
    fn enqueue_confirmation(&mut self, conf: PendingConfirmation) {
        let is_known = self
            .active_confirm
            .iter()
            .chain(&self.confirm_queue)
            .any(|d| d.request_id == Some(conf.request_id));
        if is_known {
            return;
        }
        self.confirm_queue.push_back(ConfirmDraft::from(conf));
        if self.active_confirm.is_none() {
            self.pop_next_confirmation();
        }
        // Settings may have unsaved changes: the toolbar button is enough there
        if self.screen != Screen::Settings {
            self.go_to(Screen::Links);
        }
    }

    fn pop_next_confirmation(&mut self) {
        self.active_confirm = self.confirm_queue.pop_front();
        if self.confirm_queue.is_empty() {
            self.confirm_filter.clear();
        }
    }

    fn take_queued(&mut self, key: Uuid) -> Option<ConfirmDraft> {
        let at = self.confirm_queue.iter().position(|d| d.key == key)?;
        self.confirm_queue.remove(at)
    }

    fn submit_draft(&self, draft: ConfirmDraft, start_immediately: bool) -> Task<Message> {
        self.send_ipc(draft.into_request(start_immediately))
    }

    fn dismiss_draft(&self, draft: &ConfirmDraft) -> Task<Message> {
        match draft.request_id {
            Some(request_id) => self.send_ipc(IpcRequest::DismissConfirmation { request_id }),
            None => Task::none(),
        }
    }

    fn apply_settings_to_inputs(&mut self, s: &Settings) {
        self.settings_max_concurrent_input = s.max_concurrent.to_string();
        self.settings_conns_input = s.connections_per_download.to_string();
        self.settings_partials_input = s.partials_dir.to_string_lossy().into_owned();
        self.settings_default_dest_input = s.default_download_dir.to_string_lossy().into_owned();
        self.settings_category_inputs = s
            .categories
            .iter()
            .map(|c| {
                (
                    c.name.clone(),
                    c.extensions.join(", "),
                    c.dest_dir
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                )
            })
            .collect();
        self.settings_proxy_input = s.proxy_url.clone().unwrap_or_default();
        self.settings_theme = ThemeChoice::from_core(s.theme);
        self.settings_language = LanguageChoice::from_core(s.language);
        self.settings_conflict = ConflictChoice::from_core(s.conflict_policy);
        self.settings_cookies_browser = s
            .ytdlp_cookies_browser
            .clone()
            .unwrap_or_else(|| "None".into());
        self.settings_sched_enabled = s.schedule.enabled;
        self.settings_sched_start = s.schedule.start_hour.to_string();
        self.settings_sched_end = s.schedule.end_hour.to_string();
        self.settings_sched_pause_outside = s.schedule.pause_outside_window;
        self.settings_debrid_provider = DebridChoice::from_core(s.debrid.provider);
        self.settings_debrid_api_key = s.debrid.api_key.clone();
        self.settings_debrid_endpoint = s.debrid.custom_endpoint.clone();
        self.settings_debrid_method = if s.debrid.custom_method.eq_ignore_ascii_case("GET") {
            "GET".into()
        } else {
            "POST".into()
        };
        self.settings_debrid_auth_header = s.debrid.custom_auth_header.clone();
        self.settings_debrid_json_path = s.debrid.custom_json_path.clone();
        self.settings_privacy_mode = PrivacyChoice::from_core(s.privacy.mode);
    }

    /// Looks again at which files of the Vault are in their place.
    fn refresh_vault(&self) -> Task<Message> {
        let sock = self.paths.socket_path.clone();
        let current = self.vault_items.clone();
        Task::perform(
            async move {
                match send_request(&sock, &IpcRequest::ListVault).await {
                    Ok(IpcResponse::VaultList { items, .. }) => items,
                    _ => current,
                }
            },
            Message::VaultListed,
        )
    }

    fn send_privacy_ipc(&self, req: IpcRequest) -> Task<Message> {
        let sock = self.paths.socket_path.clone();
        Task::perform(
            async move {
                match send_request(&sock, &req).await {
                    Ok(IpcResponse::Ok { message }) => Ok(message),
                    Ok(IpcResponse::Error { message }) => Err(message),
                    Ok(_) => Ok(None),
                    Err(e) => Err(e.to_string()),
                }
            },
            Message::PrivacyActionDone,
        )
    }

    fn send_ipc(&self, req: IpcRequest) -> Task<Message> {
        let sock = self.paths.socket_path.clone();
        Task::perform(
            async move {
                match send_request(&sock, &req).await {
                    Ok(IpcResponse::Error { message }) => Err(message),
                    Ok(_) => Ok(()),
                    Err(e) => Err(e.to_string()),
                }
            },
            Message::IpcActionDone,
        )
    }

    fn open_new_window(&mut self) -> Task<Message> {
        let (id, task) = window::open(main_window_settings());
        self.window_id = Some(id);
        self.sync_tray_state();
        task.map(Message::WindowOpened)
    }

    fn sync_tray_state(&mut self) {
        let window_open = self.window_id.is_some();
        let clipboard_watch = self.clipboard_watch;
        let tooltip = self.build_tray_tooltip();
        self.last_tray_tooltip = tooltip.clone();
        self.tray_handle.update(move |tray| {
            tray.window_open = window_open;
            tray.clipboard_watch = clipboard_watch;
            tray.tooltip_desc = tooltip;
        });
    }

    fn sync_kde_taskbar_progress(&mut self) {
        let mut total_bytes = 0u64;
        let mut done_bytes = 0u64;
        let mut any_active = false;
        for d in &self.downloads {
            if matches!(
                d.status,
                DownloadStatus::Downloading | DownloadStatus::Probing | DownloadStatus::Finalizing
            ) {
                any_active = true;
                if let Some(t) = d.total_size {
                    total_bytes = total_bytes.saturating_add(t);
                    done_bytes = done_bytes.saturating_add(d.downloaded_bytes.min(t));
                }
            }
        }

        let next_pct: Option<i32> = if any_active && total_bytes > 0 {
            Some(((done_bytes as f64 / total_bytes as f64) * 100.0).round() as i32)
        } else {
            None
        };

        if next_pct == self.last_kde_progress_pct {
            return;
        }
        self.last_kde_progress_pct = next_pct;

        let _ = self.taskbar_progress.send(next_pct);
    }

    fn sync_tray_tooltip(&mut self) {
        let tooltip = self.build_tray_tooltip();
        if tooltip != self.last_tray_tooltip {
            self.last_tray_tooltip = tooltip.clone();
            self.tray_handle.update(move |tray| {
                tray.tooltip_desc = tooltip;
            });
        }
    }

    fn build_tray_tooltip(&self) -> String {
        if self.downloads.is_empty() {
            return t(
                "Idle — no active downloads",
                "In attesa — nessun download attivo",
            )
            .to_string();
        }
        let active = self
            .downloads
            .iter()
            .filter(|d| {
                matches!(
                    d.status,
                    DownloadStatus::Downloading
                        | DownloadStatus::Probing
                        | DownloadStatus::Finalizing
                )
            })
            .count();
        let queued = self
            .downloads
            .iter()
            .filter(|d| d.status == DownloadStatus::Queued)
            .count();
        let paused = self
            .downloads
            .iter()
            .filter(|d| d.status == DownloadStatus::Paused)
            .count();

        let mut parts = Vec::new();
        if active > 0 {
            parts.push(format!(
                "{} {}",
                active,
                t("downloading", "in scaricamento")
            ));
            if self.total_speed_bps > 0 {
                parts.push(format!("{}/s", format_bytes(self.total_speed_bps)));
            }
        }
        if queued > 0 {
            parts.push(format!("{} {}", queued, t("queued", "in coda")));
        }
        if paused > 0 {
            parts.push(format!("{} {}", paused, t("paused", "in pausa")));
        }
        if parts.is_empty() {
            format!(
                "{} {}",
                self.downloads.len(),
                t("downloads in list", "download in lista")
            )
        } else {
            parts.join(" • ")
        }
    }

    fn ensure_window_open(&mut self) -> Task<Message> {
        if let Some(id) = self.window_id {
            window::gain_focus(id)
        } else {
            self.open_new_window()
        }
    }

    fn quit_app(&self) -> Task<Message> {
        let sock = self.paths.socket_path.clone();
        Task::perform(
            async move {
                let _ = send_request(&sock, &IpcRequest::Shutdown).await;
            },
            |_| Message::DaemonEventReceived(DaemonEvent::ShuttingDown),
        )
    }
}

fn mcp_config_snippet() -> String {
    let exe_path = std::env::current_exe()
        .ok()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "catchyall".to_string());
    format!(
        "{{\n  \"mcpServers\": {{\n    \"catchyall\": {{\n      \"command\": \"{exe_path}\",\n      \"args\": [\"mcp\"]\n    }}\n  }}\n}}"
    )
}

fn main_window_settings() -> window::Settings {
    window::Settings {
        size: Size::new(940.0, 620.0),
        min_size: Some(Size::new(680.0, 420.0)),
        exit_on_close_request: false,
        platform_specific: window::settings::PlatformSpecific {
            application_id: "org.catchyall.CatchyAll".to_string(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn card_style(theme: &Theme) -> container::Style {
    let is_light = matches!(theme, Theme::Light);
    container::Style {
        background: Some(Background::Color(if is_light {
            Color::from_rgb(0.94, 0.95, 0.97)
        } else {
            Color::from_rgb(0.14, 0.15, 0.18)
        })),
        border: Border {
            color: if is_light {
                Color::from_rgb(0.80, 0.83, 0.88)
            } else {
                Color::from_rgb(0.24, 0.26, 0.31)
            },
            width: 1.0,
            radius: 8.0.into(),
        },
        ..Default::default()
    }
}

fn modal_style(theme: &Theme) -> container::Style {
    let is_light = matches!(theme, Theme::Light);
    container::Style {
        background: Some(Background::Color(if is_light {
            Color::from_rgb(0.91, 0.94, 0.98)
        } else {
            Color::from_rgb(0.11, 0.14, 0.19)
        })),
        border: Border {
            color: Color::from_rgb(0.12, 0.62, 0.72),
            width: 1.5,
            radius: 10.0.into(),
        },
        ..Default::default()
    }
}

fn truncate_url(url: &str, max_chars: usize) -> String {
    let total = url.chars().count();
    if total <= max_chars || max_chars < 16 {
        return url.to_string();
    }
    let head_len = (max_chars * 2) / 3;
    let tail_len = max_chars.saturating_sub(head_len + 1);
    let head: String = url.chars().take(head_len).collect();
    let tail: String = url.chars().skip(total.saturating_sub(tail_len)).collect();
    format!("{head}…{tail}")
}

fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GiB", b / GB)
    } else if b >= MB {
        format!("{:.2} MiB", b / MB)
    } else if b >= KB {
        format!("{:.1} KiB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

fn format_duration(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}h {m:02}m")
    } else if m > 0 {
        format!("{m}m {s:02}s")
    } else {
        format!("{s}s")
    }
}
