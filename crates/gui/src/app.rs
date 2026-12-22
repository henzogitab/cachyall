use crate::i18n::ResolvedLang;
use crate::ipc_client::{run_event_stream, send_request};
use crate::tray::{CachyAllTray, TrayCommand, spawn_kde_tray};
use cachyall_core::{
    AddDownloadParams, AppPaths, ConflictPolicy, DaemonEvent, DebridConfig, DebridProvider,
    DownloadHeaders, DownloadKind, DownloadSnapshot, DownloadStatus, GrabbedLink, IpcRequest,
    IpcResponse, Language, MediaMode, MediaOptions, MediaProbeResult, PendingConfirmation,
    PostQueueAction, PrivacyConfig, PrivacyMode, ProbeResult, ScheduleConfig, Settings, ThemeMode,
    VaultSnapshot,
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
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedReceiver;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveTab {
    Downloads,
    LinkGrabber,
    Vault,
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
            Self::Off => write!(f, "Disattivata (normale)"),
            Self::Discreet => write!(
                f,
                "A1 — Discreto (maschera UI/notifiche, ripristina al termine)"
            ),
            Self::VaultNames => write!(f, "A2 — Vault Nomi (file anonimi ca_*.dat fino a sblocco)"),
            Self::VaultEncrypted => {
                write!(f, "B — Total Privacy (cifratura AES-256-GCM .cachyvault)")
            }
        }
    }
}

const PRIVACY_CHOICES: &[PrivacyChoice] = &[
    PrivacyChoice::Off,
    PrivacyChoice::Discreet,
    PrivacyChoice::VaultNames,
    PrivacyChoice::VaultEncrypted,
];

/// Minutes without using the Vault before the session locks itself (0 = never).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoLockPreset(u32);

impl std::fmt::Display for AutoLockPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            0 => write!(f, "Mai / Never"),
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
        write!(f, "{}", self.label)
    }
}

const SPEED_PRESETS: &[SpeedPreset] = &[
    SpeedPreset {
        label: "Illimitato",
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
        write!(f, "{}", self.label)
    }
}

fn best_quality_preset() -> QualityPreset {
    QualityPreset {
        label: "Migliore disponibile".into(),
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
    let Some(heights) = probe
        .map(|p| &p.available_heights)
        .filter(|h| !h.is_empty())
    else {
        return default_quality_presets();
    };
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
        !matches!(self, Self::SubtitlesOnly)
    }

    fn to_core(self) -> MediaMode {
        match self {
            Self::VideoAudio => MediaMode::VideoAudio,
            Self::VideoSubtitlesSeparate => MediaMode::VideoSubtitlesSeparate,
            Self::VideoSubtitlesBurned => MediaMode::VideoSubtitlesBurned,
            Self::AudioOnly => MediaMode::AudioOnly,
            Self::SubtitlesOnly => MediaMode::SubtitlesOnly,
        }
    }
}

impl std::fmt::Display for MediaModeChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::VideoAudio => write!(f, "Video + Audio"),
            Self::VideoSubtitlesSeparate => write!(f, "Video + Sottotitoli (file .srt)"),
            Self::VideoSubtitlesBurned => write!(f, "Video + Sottotitoli (stampati)"),
            Self::AudioOnly => write!(f, "Solo Audio"),
            Self::SubtitlesOnly => write!(f, "Solo Sottotitoli (.srt)"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubLangPreset {
    pub label: &'static str,
    pub value: &'static str,
}

impl std::fmt::Display for SubLangPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.label)
    }
}

const SUB_LANG_PRESETS: &[SubLangPreset] = &[
    SubLangPreset {
        label: "Sub: IT + EN",
        value: "it.*,en.*",
    },
    SubLangPreset {
        label: "Sub: Italiano",
        value: "it.*",
    },
    SubLangPreset {
        label: "Sub: Inglese",
        value: "en.*",
    },
    SubLangPreset {
        label: "Sub: Tutte",
        value: "all",
    },
];

const MEDIA_MODES: &[MediaModeChoice] = &[
    MediaModeChoice::VideoAudio,
    MediaModeChoice::VideoSubtitlesSeparate,
    MediaModeChoice::VideoSubtitlesBurned,
    MediaModeChoice::AudioOnly,
    MediaModeChoice::SubtitlesOnly,
];
const VIDEO_FORMATS: &[&str] = &["mp4", "mkv", "webm"];
const AUDIO_FORMATS: &[&str] = &["mp3", "opus", "m4a", "flac"];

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
            Self::None => write!(f, "Nulla"),
            Self::Suspend => write!(f, "Sospendi PC"),
            Self::Shutdown => write!(f, "Spegni PC"),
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
            Self::Dark => write!(f, "Scuro"),
            Self::Light => write!(f, "Chiaro"),
        }
    }
}

const THEME_CHOICES: &[ThemeChoice] = &[ThemeChoice::Dark, ThemeChoice::Light];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LanguageChoice {
    Auto,
    En,
    It,
}

impl LanguageChoice {
    fn from_core(l: Language) -> Self {
        match l {
            Language::Auto => Self::Auto,
            Language::En => Self::En,
            Language::It => Self::It,
        }
    }

    fn to_core(self) -> Language {
        match self {
            Self::Auto => Language::Auto,
            Self::En => Language::En,
            Self::It => Language::It,
        }
    }
}

impl std::fmt::Display for LanguageChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auto => write!(f, "Auto (Sistema)"),
            Self::En => write!(f, "English"),
            Self::It => write!(f, "Italiano"),
        }
    }
}

const LANGUAGE_CHOICES: &[LanguageChoice] =
    &[LanguageChoice::Auto, LanguageChoice::En, LanguageChoice::It];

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
            Self::Rename => write!(f, "Rename / Rinomina (1)"),
            Self::Overwrite => write!(f, "Overwrite / Sovrascrivi"),
            Self::Skip => write!(f, "Skip / Salta"),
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
            Self::None => write!(f, "Nessuno / None"),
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
            Self::Custom => write!(f, "Custom (API personalizzata)"),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefixChoice {
    None,
    UploadDate,
    PlaylistIndex,
}

impl std::fmt::Display for PrefixChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "Nome originale"),
            Self::UploadDate => write!(f, "Data uscita (YYYY-MM-DD)"),
            Self::PlaylistIndex => write!(f, "Numero ordine (001, 002...)"),
        }
    }
}

const PREFIX_CHOICES: &[PrefixChoice] = &[
    PrefixChoice::None,
    PrefixChoice::UploadDate,
    PrefixChoice::PlaylistIndex,
];

#[derive(Debug, Clone)]
struct SessionCompleted {
    filename: String,
    dest_path: PathBuf,
    total_bytes: u64,
    checksum_verified: Option<bool>,
}

#[derive(Debug, Clone)]
struct ConfirmDraft {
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
    file_password: String,
}

#[derive(Debug, Clone)]
struct UpdateLinkDraft {
    download_id: Uuid,
    filename: String,
    new_url: String,
}

#[derive(Debug, Clone)]
pub enum FolderPickTarget {
    ConfirmDest,
    GrabberDest,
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
    SelectTab(ActiveTab),
    OpenAddUrlModal,
    CloseAddUrlModal,
    AddUrlInputChanged(String),
    ProbeManualUrl,
    ManualProbeCompleted(Result<ManualProbeOutcome, String>),
    PauseAll,
    ResumeAll,
    RetryErrors,
    SpeedPresetSelected(SpeedPreset),
    PostQueueChoiceSelected(PostQueueChoice),
    ToggleClipboardWatch,
    ClipboardTick,
    ClipboardRead(Option<String>),
    ToggleSettings,
    QuitApp,

    // Confirmation dialog
    ConfirmFilenameChanged(String),
    ConfirmDestChanged(String),
    ConfirmChecksumChanged(String),
    ConfirmMediaModeChanged(MediaModeChoice),
    ConfirmQualityChanged(QualityPreset),
    ConfirmFormatChanged(String),
    ConfirmSubLangChanged(SubLangPreset),
    ConfirmEmbedMetadataToggled(bool),
    ConfirmSponsorBlockToggled(bool),
    ConfirmClipRangeChanged(String),
    ConfirmPrefixDateToggled(bool),
    ConfirmFilePasswordChanged(String),
    ConfirmSendPlaylistToGrabber,
    BrowseFolder(FolderPickTarget),
    FolderPicked(FolderPickTarget, Option<PathBuf>),
    ConfirmSubmit { start_immediately: bool },
    ConfirmCancel,

    // LinkGrabber tab
    GrabberInputChanged(String),
    GrabberImportTxt,
    GrabberTxtPicked(Option<PathBuf>),
    GrabberAnalyze,
    GrabberAnalyzeDone(Result<Vec<GrabbedLink>, String>),
    GrabberToggleItem(Uuid, bool),
    GrabberFilterChanged(String),
    GrabberSelectAll(bool),
    GrabberPlaylistSubfolderToggled(bool),
    GrabberDestChanged(String),
    GrabberMediaModeChanged(MediaModeChoice),
    GrabberQualityChanged(QualityPreset),
    GrabberFormatChanged(String),
    GrabberSubLangChanged(SubLangPreset),
    GrabberEmbedMetadataToggled(bool),
    GrabberSponsorBlockToggled(bool),
    GrabberPrefixSelected(PrefixChoice),
    GrabberStartSelected { start_immediately: bool },
    GrabberClear,

    // Per-download actions
    PauseDownload(Uuid),
    ResumeDownload(Uuid),
    ReleaseVault(PathBuf),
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
    PrivacyConfirmDisable { unlock_all: bool },
    PrivacyCancelDisable,
    PrivacyToggleChangeMaster,
    PrivacyChangeCurrentChanged(String),
    PrivacyChangeNewChanged(String),
    PrivacyChangeConfirmChanged(String),
    PrivacySubmitChangeMaster,
    PrivacyRequestResetMaster,
    PrivacyConfirmResetMaster { unlock_all: bool },
    PrivacyCancelResetMaster,
    PrivacyUnlockSession,
    PrivacyLockSession,
    VaultAutoLockSelected(AutoLockPreset),
    VaultLockWithScreenToggled(bool),
    PrivacyToggleReveal,
    VaultItemPasswordChanged(Uuid, String),
    DownloadPasswordSubmit(Uuid),
    VaultUnlockItem(Uuid),
    VaultUnlockAll,
    VaultDeleteItem(Uuid),
    PrivacyActionDone(Result<Option<String>, String>),
}

pub struct CachyAllApp {
    paths: AppPaths,
    active_tab: ActiveTab,
    downloads: Vec<DownloadSnapshot>,
    session_completed: Vec<SessionCompleted>,
    total_speed_bps: u64,
    settings: Settings,
    post_queue_action: PostQueueAction,
    status_banner: Option<String>,
    window_id: Option<window::Id>,

    // Modals / views
    show_settings: bool,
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
    has_ffmpeg: bool,
    ytdlp_version_label: String,
    ffmpeg_version_label: String,

    // Privacy & Vault state
    vault_items: Vec<VaultSnapshot>,
    privacy_unlocked: bool,
    privacy_reveal_names: bool,
    settings_privacy_mode: PrivacyChoice,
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

    show_add_url: bool,
    add_url_input: String,
    probing_manual: bool,

    confirm_queue: VecDeque<PendingConfirmation>,
    active_confirm: Option<ConfirmDraft>,
    update_link_draft: Option<UpdateLinkDraft>,

    // LinkGrabber state
    grabber_input: String,
    grabber_busy: bool,
    grabber_items: Vec<GrabbedLink>,
    grabber_filter: String,
    grabber_playlist_subfolder: bool,
    grabber_dest_dir: String,
    grabber_media_mode: MediaModeChoice,
    grabber_quality: QualityPreset,
    grabber_format: String,
    grabber_sub_lang: SubLangPreset,
    grabber_embed_metadata: bool,
    grabber_sponsorblock: bool,
    grabber_prefix: PrefixChoice,

    // Channels & tray handle
    daemon_rx: Arc<tokio::sync::Mutex<Option<UnboundedReceiver<DaemonEvent>>>>,
    tray_rx: Arc<tokio::sync::Mutex<Option<UnboundedReceiver<TrayCommand>>>>,
    tray_handle: ksni::Handle<CachyAllTray>,
    last_tray_tooltip: String,
}

impl CachyAllApp {
    pub fn new(paths: AppPaths) -> (Self, Task<Message>) {
        let (daemon_tx, daemon_rx) = tokio::sync::mpsc::unbounded_channel();
        let (tray_tx, tray_rx) = tokio::sync::mpsc::unbounded_channel();

        let initial_lang = ResolvedLang::from_setting(Language::Auto);
        let tray_handle = spawn_kde_tray(tray_tx, initial_lang);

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
            language: Language::Auto,
            conflict_policy: ConflictPolicy::Rename,
            ytdlp_cookies_browser: None,
            schedule: ScheduleConfig::default(),
            debrid: DebridConfig::default(),
            privacy: PrivacyConfig::default(),
            vault_auto_lock_minutes: 0,
            vault_lock_with_screen: false,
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
                    Ok(_) => Err("Unexpected response from cachyalld".into()),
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

        let ytdlp_ver = cachyall_core::ytdlp::ytdlp_version();
        let ffmpeg_ver = cachyall_core::ytdlp::ffmpeg_version();

        let app = Self {
            paths,
            active_tab: ActiveTab::Downloads,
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
            settings_language: LanguageChoice::Auto,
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
            has_ffmpeg: ffmpeg_ver.is_some(),
            ytdlp_version_label: ytdlp_ver.unwrap_or_else(|| "Non installato".into()),
            ffmpeg_version_label: ffmpeg_ver.unwrap_or_else(|| "Non installato".into()),
            vault_items: Vec::new(),
            privacy_unlocked: false,
            privacy_reveal_names: false,
            settings_privacy_mode: PrivacyChoice::Off,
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
            show_settings: false,
            settings_tab: SettingsTab::Folders,
            show_add_url: false,
            add_url_input: String::new(),
            probing_manual: false,
            confirm_queue: VecDeque::new(),
            active_confirm: None,
            update_link_draft: None,
            grabber_input: String::new(),
            grabber_busy: false,
            grabber_items: Vec::new(),
            grabber_filter: String::new(),
            grabber_playlist_subfolder: true,
            grabber_dest_dir: default_dest_str,
            grabber_media_mode: MediaModeChoice::VideoAudio,
            grabber_quality: best_quality_preset(),
            grabber_format: "mp4".into(),
            grabber_sub_lang: SUB_LANG_PRESETS[0],
            grabber_embed_metadata: true,
            grabber_sponsorblock: false,
            grabber_prefix: PrefixChoice::None,
            daemon_rx: Arc::new(tokio::sync::Mutex::new(Some(daemon_rx))),
            tray_rx: Arc::new(tokio::sync::Mutex::new(Some(tray_rx))),
            tray_handle,
            last_tray_tooltip: String::new(),
        };

        (app, Task::batch([init_task, open_task]))
    }

    pub fn title(&self, _id: window::Id) -> String {
        if self.total_speed_bps > 0 {
            format!("CachyAll — {}/s", format_bytes(self.total_speed_bps))
        } else {
            "CachyAll".into()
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
                self.grabber_dest_dir =
                    settings.default_download_dir.to_string_lossy().into_owned();
                self.settings = settings;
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
                self.status_banner = Some(format!("Errore connessione daemon: {e}"));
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
                    let notif_body = if self.settings.privacy.mode == PrivacyMode::Off {
                        format!(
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
                        format!(
                            "Download protetto completato ({}){}",
                            format_bytes(total_bytes),
                            check_note
                        )
                    };
                    let _ = notify_rust::Notification::new()
                        .summary("CachyAll — Download completato")
                        .body(&notif_body)
                        .icon("org.cachyall.CachyAll")
                        .show();
                    Task::none()
                }
                DaemonEvent::SettingsUpdated { settings } => {
                    self.apply_settings_to_inputs(&settings);
                    self.settings = settings;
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
                    if !privacy_unlocked {
                        self.privacy_reveal_names = false;
                    }
                    Task::none()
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
                self.active_tab = tab;
                self.show_settings = false;
                Task::none()
            }
            Message::OpenAddUrlModal => {
                self.show_add_url = true;
                self.add_url_input.clear();
                self.status_banner = None;
                Task::none()
            }
            Message::CloseAddUrlModal => {
                self.show_add_url = false;
                self.probing_manual = false;
                Task::none()
            }
            Message::AddUrlInputChanged(s) => {
                self.add_url_input = s;
                Task::none()
            }
            Message::ProbeManualUrl => {
                let url = self.add_url_input.trim().to_string();
                if url.is_empty() {
                    return Task::none();
                }
                self.probing_manual = true;
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        match send_request(
                            &sock,
                            &IpcRequest::ProbeUrl {
                                url,
                                headers: DownloadHeaders::default(),
                            },
                        )
                        .await
                        {
                            Ok(IpcResponse::Probe { result }) => {
                                Ok(ManualProbeOutcome::Http(result))
                            }
                            Ok(IpcResponse::MediaProbe { result }) => {
                                Ok(ManualProbeOutcome::Media(result))
                            }
                            Ok(IpcResponse::Error { message }) => Err(message),
                            Ok(_) => Err("Risposta inattesa dal daemon".into()),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    Message::ManualProbeCompleted,
                )
            }
            Message::ManualProbeCompleted(res) => {
                self.probing_manual = false;
                self.show_add_url = false;
                let raw_url = self.add_url_input.trim().to_string();

                match res {
                    Ok(ManualProbeOutcome::Http(p)) => {
                        let dest_dir = cachyall_core::config::suggest_dest_dir(
                            &p.filename,
                            false,
                            None,
                            &self.settings,
                        )
                        .to_string_lossy()
                        .into_owned();
                        self.active_confirm = Some(ConfirmDraft {
                            request_id: None,
                            url: p.final_url.clone(),
                            filename: p.filename.clone(),
                            dest_dir,
                            checksum: String::new(),
                            headers: DownloadHeaders::default(),
                            probe: Some(p),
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
                            file_password: String::new(),
                        });
                    }
                    Ok(ManualProbeOutcome::Media(m)) => {
                        let name = cachyall_core::engine::sanitize_filename(&m.title);
                        let dest_dir = cachyall_core::config::suggest_dest_dir(
                            &name,
                            true,
                            Some(MediaMode::VideoAudio),
                            &self.settings,
                        )
                        .to_string_lossy()
                        .into_owned();
                        let q_opts = quality_presets_from_probe(Some(&m));
                        self.active_confirm = Some(ConfirmDraft {
                            request_id: None,
                            url: m.url.clone(),
                            filename: name,
                            dest_dir,
                            checksum: String::new(),
                            headers: DownloadHeaders::default(),
                            probe: None,
                            is_media: true,
                            media_probe: Some(m),
                            media_mode: MediaModeChoice::VideoAudio,
                            quality: best_quality_preset(),
                            quality_options: q_opts,
                            format: "mp4".into(),
                            sub_lang: SUB_LANG_PRESETS[0],
                            embed_metadata: true,
                            sponsorblock_remove: false,
                            clip_range: String::new(),
                            prefix_upload_date: false,
                            file_password: String::new(),
                        });
                    }
                    Err(e) => {
                        self.status_banner = Some(format!("Analisi: {e}"));
                        let is_media = cachyall_core::ytdlp::is_media_url(&raw_url);
                        let name = cachyall_core::engine::filename_from_url(&raw_url);
                        let dest_dir = cachyall_core::config::suggest_dest_dir(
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
                        self.active_confirm = Some(ConfirmDraft {
                            request_id: None,
                            url: raw_url,
                            filename: name,
                            dest_dir,
                            checksum: String::new(),
                            headers: DownloadHeaders::default(),
                            probe: None,
                            is_media,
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
                            file_password: String::new(),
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
                        self.lang()
                            .t(
                                "Monitoraggio appunti ATTIVO: i link copiati verranno analizzati nel LinkGrabber.",
                                "Clipboard monitor ON: copied URLs will be sent to LinkGrabber.",
                            )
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
                    self.status_banner = Some(format!(
                        "Link catturato dagli appunti → LinkGrabber: {}",
                        truncate_url(&trimmed, 72)
                    ));
                    let sock = self.paths.socket_path.clone();
                    return Task::perform(
                        async move {
                            match send_request(
                                &sock,
                                &IpcRequest::GrabLinks {
                                    urls: vec![trimmed],
                                    headers: DownloadHeaders::default(),
                                },
                            )
                            .await
                            {
                                Ok(IpcResponse::Grabbed { items }) => Ok(items),
                                Ok(IpcResponse::Error { message }) => Err(message),
                                Ok(_) => Err("Risposta inattesa dal daemon".into()),
                                Err(e) => Err(e.to_string()),
                            }
                        },
                        Message::GrabberAnalyzeDone,
                    );
                }
                Task::none()
            }
            Message::ClipboardRead(None) => Task::none(),
            Message::ToggleSettings => {
                self.show_settings = !self.show_settings;
                if self.show_settings {
                    self.apply_settings_to_inputs(&self.settings.clone());
                }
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
            Message::ConfirmChecksumChanged(s) => {
                if let Some(d) = &mut self.active_confirm {
                    d.checksum = s;
                }
                Task::none()
            }
            Message::ConfirmMediaModeChanged(mode) => {
                if let Some(d) = &mut self.active_confirm {
                    d.media_mode = mode;
                    d.format = if mode.is_video() {
                        "mp4".into()
                    } else {
                        "mp3".into()
                    };
                    d.dest_dir = cachyall_core::config::suggest_dest_dir(
                        &d.filename,
                        true,
                        Some(mode.to_core()),
                        &self.settings,
                    )
                    .to_string_lossy()
                    .into_owned();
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
            Message::ConfirmSendPlaylistToGrabber => {
                if let Some(draft) = self.active_confirm.take() {
                    if let Some(mp) = draft.media_probe {
                        let pl_name = cachyall_core::engine::sanitize_filename(&mp.title);
                        for entry in mp.entries {
                            self.grabber_items.push(GrabbedLink {
                                id: Uuid::new_v4(),
                                url: entry.url,
                                filename: cachyall_core::engine::sanitize_filename(&entry.title),
                                is_media: true,
                                total_size: None,
                                duration_secs: entry.duration_secs,
                                available_heights: mp.available_heights.clone(),
                                headers: draft.headers.clone(),
                                probe: None,
                                selected: true,
                                playlist_title: Some(pl_name.clone()),
                            });
                        }
                    }
                    self.active_tab = ActiveTab::LinkGrabber;
                    self.pop_next_confirmation();
                    if let Some(req_id) = draft.request_id {
                        return self
                            .send_ipc(IpcRequest::DismissConfirmation { request_id: req_id });
                    }
                }
                Task::none()
            }
            Message::BrowseFolder(target) => {
                let initial_dir = match &target {
                    FolderPickTarget::ConfirmDest => self
                        .active_confirm
                        .as_ref()
                        .map(|d| PathBuf::from(&d.dest_dir))
                        .unwrap_or_else(|| self.settings.default_download_dir.clone()),
                    FolderPickTarget::GrabberDest => PathBuf::from(&self.grabber_dest_dir),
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
                    FolderPickTarget::GrabberDest => self.grabber_dest_dir = s,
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
                if let Some(draft) = self.active_confirm.take() {
                    self.pop_next_confirmation();
                    let (kind, media_options) = if draft.is_media {
                        (
                            DownloadKind::Media,
                            Some(MediaOptions {
                                mode: draft.media_mode.to_core(),
                                max_height: draft.quality.max_height,
                                format: draft.format,
                                sub_lang: if draft.media_mode.has_subtitles() {
                                    Some(draft.sub_lang.value.to_string())
                                } else {
                                    None
                                },
                                embed_metadata: draft.embed_metadata,
                                sponsorblock_remove: draft.sponsorblock_remove,
                                clip_range: {
                                    let r = draft.clip_range.trim().to_string();
                                    if r.is_empty() { None } else { Some(r) }
                                },
                                prefix_upload_date: draft.prefix_upload_date,
                            }),
                        )
                    } else {
                        (DownloadKind::Http, None)
                    };
                    let expected_checksum = if !draft.is_media && !draft.checksum.trim().is_empty()
                    {
                        Some(draft.checksum.trim().to_string())
                    } else {
                        None
                    };
                    let params = AddDownloadParams {
                        url: draft.url,
                        filename: Some(draft.filename),
                        dest_dir: Some(PathBuf::from(draft.dest_dir)),
                        headers: draft.headers,
                        start_immediately,
                        probe: draft.probe,
                        confirmation_id: draft.request_id,
                        kind,
                        media_options,
                        expected_checksum,
                        file_password: {
                            if draft.file_password.is_empty() {
                                None
                            } else {
                                Some(draft.file_password)
                            }
                        },
                    };
                    self.active_tab = ActiveTab::Downloads;
                    return self.send_ipc(IpcRequest::AddDownload { params });
                }
                Task::none()
            }
            Message::ConfirmCancel => {
                if let Some(draft) = self.active_confirm.take() {
                    self.pop_next_confirmation();
                    if let Some(req_id) = draft.request_id {
                        return self
                            .send_ipc(IpcRequest::DismissConfirmation { request_id: req_id });
                    }
                }
                Task::none()
            }

            // LinkGrabber
            Message::GrabberInputChanged(s) => {
                self.grabber_input = s;
                Task::none()
            }
            Message::GrabberImportTxt => Task::perform(
                async move {
                    rfd::AsyncFileDialog::new()
                        .add_filter("Text list", &["txt", "lst"])
                        .pick_file()
                        .await
                        .map(|h| h.path().to_path_buf())
                },
                Message::GrabberTxtPicked,
            ),
            Message::GrabberTxtPicked(Some(path)) => match std::fs::read_to_string(&path) {
                Ok(content) => {
                    let urls: Vec<String> = content
                        .lines()
                        .map(str::trim)
                        .filter(|l| l.starts_with("http://") || l.starts_with("https://"))
                        .map(String::from)
                        .collect();
                    if urls.is_empty() {
                        self.status_banner = Some(
                            self.lang()
                                .t(
                                    "Nessun URL valido trovato nel file .txt",
                                    "No valid URLs found in the .txt file",
                                )
                                .into(),
                        );
                        return Task::none();
                    }
                    self.grabber_busy = true;
                    let sock = self.paths.socket_path.clone();
                    Task::perform(
                        async move {
                            match send_request(
                                &sock,
                                &IpcRequest::GrabLinks {
                                    urls,
                                    headers: DownloadHeaders::default(),
                                },
                            )
                            .await
                            {
                                Ok(IpcResponse::Grabbed { items }) => Ok(items),
                                Ok(IpcResponse::Error { message }) => Err(message),
                                Ok(_) => Err("Unexpected daemon response".into()),
                                Err(e) => Err(e.to_string()),
                            }
                        },
                        Message::GrabberAnalyzeDone,
                    )
                }
                Err(e) => {
                    self.status_banner = Some(format!("Errore lettura file: {e}"));
                    Task::none()
                }
            },
            Message::GrabberTxtPicked(None) => Task::none(),
            Message::GrabberAnalyze => {
                let urls: Vec<String> = self
                    .grabber_input
                    .split_whitespace()
                    .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
                    .map(|s| s.to_string())
                    .collect();
                if urls.is_empty() {
                    return Task::none();
                }
                self.grabber_busy = true;
                self.status_banner = None;
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        match send_request(
                            &sock,
                            &IpcRequest::GrabLinks {
                                urls,
                                headers: DownloadHeaders::default(),
                            },
                        )
                        .await
                        {
                            Ok(IpcResponse::Grabbed { items }) => Ok(items),
                            Ok(IpcResponse::Error { message }) => Err(message),
                            Ok(_) => Err("Risposta inattesa dal daemon".into()),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    Message::GrabberAnalyzeDone,
                )
            }
            Message::GrabberAnalyzeDone(Ok(items)) => {
                self.grabber_busy = false;
                self.grabber_input.clear();
                self.grabber_items.extend(items);
                Task::none()
            }
            Message::GrabberAnalyzeDone(Err(e)) => {
                self.grabber_busy = false;
                self.status_banner = Some(format!("Errore LinkGrabber: {e}"));
                Task::none()
            }
            Message::GrabberToggleItem(id, checked) => {
                if let Some(item) = self.grabber_items.iter_mut().find(|i| i.id == id) {
                    item.selected = checked;
                }
                Task::none()
            }
            Message::GrabberFilterChanged(s) => {
                self.grabber_filter = s;
                Task::none()
            }
            Message::GrabberSelectAll(select) => {
                let q = self.grabber_filter.trim().to_ascii_lowercase();
                for item in &mut self.grabber_items {
                    if q.is_empty()
                        || item.filename.to_ascii_lowercase().contains(&q)
                        || item.url.to_ascii_lowercase().contains(&q)
                    {
                        item.selected = select;
                    }
                }
                Task::none()
            }
            Message::GrabberPlaylistSubfolderToggled(v) => {
                self.grabber_playlist_subfolder = v;
                Task::none()
            }
            Message::GrabberDestChanged(s) => {
                self.grabber_dest_dir = s;
                Task::none()
            }
            Message::GrabberMediaModeChanged(mode) => {
                self.grabber_media_mode = mode;
                self.grabber_format = if mode.is_video() {
                    "mp4".into()
                } else {
                    "mp3".into()
                };
                Task::none()
            }
            Message::GrabberQualityChanged(q) => {
                self.grabber_quality = q;
                Task::none()
            }
            Message::GrabberFormatChanged(f) => {
                self.grabber_format = f;
                Task::none()
            }
            Message::GrabberSubLangChanged(lang) => {
                self.grabber_sub_lang = lang;
                Task::none()
            }
            Message::GrabberEmbedMetadataToggled(v) => {
                self.grabber_embed_metadata = v;
                Task::none()
            }
            Message::GrabberSponsorBlockToggled(v) => {
                self.grabber_sponsorblock = v;
                Task::none()
            }
            Message::GrabberPrefixSelected(p) => {
                self.grabber_prefix = p;
                Task::none()
            }
            Message::GrabberStartSelected { start_immediately } => {
                let selected: Vec<GrabbedLink> = self
                    .grabber_items
                    .iter()
                    .filter(|i| i.selected)
                    .cloned()
                    .collect();
                if selected.is_empty() {
                    return Task::none();
                }
                self.grabber_items.retain(|i| !i.selected);
                self.active_tab = ActiveTab::Downloads;

                let dest_dir = PathBuf::from(&self.grabber_dest_dir);
                let use_pl_subfolder = self.grabber_playlist_subfolder;
                let prefix_choice = self.grabber_prefix;
                let media_opts = MediaOptions {
                    mode: self.grabber_media_mode.to_core(),
                    max_height: self.grabber_quality.max_height,
                    format: self.grabber_format.clone(),
                    sub_lang: if self.grabber_media_mode.has_subtitles() {
                        Some(self.grabber_sub_lang.value.to_string())
                    } else {
                        None
                    },
                    embed_metadata: self.grabber_embed_metadata,
                    sponsorblock_remove: self.grabber_sponsorblock,
                    clip_range: None,
                    prefix_upload_date: prefix_choice == PrefixChoice::UploadDate,
                };

                let total_selected = selected.len();
                let width = if total_selected >= 1000 { 4 } else { 3 };
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        for (idx, item) in selected.into_iter().enumerate() {
                            let final_name = if prefix_choice == PrefixChoice::PlaylistIndex {
                                format!("{:0width$} - {}", idx + 1, item.filename, width = width)
                            } else {
                                item.filename
                            };
                            let item_dest = if use_pl_subfolder {
                                if let Some(pl) =
                                    item.playlist_title.filter(|s| !s.trim().is_empty())
                                {
                                    dest_dir.join(pl)
                                } else {
                                    dest_dir.clone()
                                }
                            } else {
                                dest_dir.clone()
                            };
                            let params = AddDownloadParams {
                                url: item.url,
                                filename: Some(final_name),
                                dest_dir: Some(item_dest),
                                headers: item.headers,
                                start_immediately,
                                probe: item.probe,
                                confirmation_id: None,
                                kind: if item.is_media {
                                    DownloadKind::Media
                                } else {
                                    DownloadKind::Http
                                },
                                media_options: if item.is_media {
                                    Some(media_opts.clone())
                                } else {
                                    None
                                },
                                expected_checksum: None,
                                file_password: None,
                            };
                            let _ = send_request(&sock, &IpcRequest::AddDownload { params }).await;
                        }
                        Ok(())
                    },
                    Message::IpcActionDone,
                )
            }
            Message::GrabberClear => {
                self.grabber_items.clear();
                Task::none()
            }

            // Per-download actions
            Message::PauseDownload(id) => self.send_ipc(IpcRequest::Pause { id }),
            Message::ReleaseVault(mount) => self.send_ipc(IpcRequest::ReleaseVault { mount }),
            Message::ResumeDownload(id) => self.send_ipc(IpcRequest::Resume { id }),
            Message::CancelDownload(id) => self.send_ipc(IpcRequest::Cancel { id }),
            Message::CopyDownloadUrl(url) => {
                self.status_banner = Some(
                    self.lang()
                        .t("URL copiato negli appunti.", "URL copied to clipboard.")
                        .into(),
                );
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
                Task::none()
            }
            Message::UpdateLinkInputChanged(s) => {
                if let Some(d) = &mut self.update_link_draft {
                    d.new_url = s;
                }
                Task::none()
            }
            Message::SubmitUpdateLink => {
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
                self.show_settings = false;
                self.apply_settings_to_inputs(&self.settings.clone());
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
                self.sync_tray_state();
                Task::none()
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
                self.debrid_test_status = Some(
                    self.lang()
                        .t("Verifica API Key in corso...", "Checking API key...")
                        .into(),
                );
                let sock = self.paths.socket_path.clone();
                Task::perform(
                    async move {
                        match send_request(&sock, &IpcRequest::TestDebrid { config }).await {
                            Ok(IpcResponse::Ok { message }) => {
                                Ok(message.unwrap_or_else(|| "OK".into()))
                            }
                            Ok(IpcResponse::Error { message }) => Err(message),
                            Ok(_) => Err("Unexpected response".into()),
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
                    self.lang()
                        .t(
                            "Configurazione JSON MCP copiata negli appunti!",
                            "MCP JSON configuration copied to clipboard!",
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
                self.show_settings = false;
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
                match cachyall_core::vault::passphrase_from_keyfile(&path) {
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
                            self.lang()
                                .t(
                                    "Chiave caricata dal file (solo in RAM, percorso non salvato).",
                                    "Key loaded from file (RAM only, path not saved).",
                                )
                                .into(),
                        );
                    }
                    Err(e) => {
                        self.status_banner = Some(format!("Errore lettura file chiave: {e}"));
                    }
                }
                Task::none()
            }
            Message::PrivacyKeyfilePicked(_, None) => Task::none(),
            Message::PrivacyApplyMode => {
                let target = self.settings_privacy_mode.to_core();
                let pass = self.privacy_passphrase_input.clone();
                let has_master = self.settings.privacy.master_salt.is_some();
                if (has_master || target != PrivacyMode::Off) && pass.is_empty() {
                    self.status_banner = Some(
                        self.lang()
                            .t(
                                "Inserisci la Master Passphrase (o caricala da file .txt) per applicare.",
                                "Enter the Master Passphrase (or load a .txt keyfile) to apply.",
                            )
                            .into(),
                    );
                    return Task::none();
                }
                if !has_master && target != PrivacyMode::Off {
                    let confirm = self.privacy_passphrase_confirm_input.as_str();
                    if pass != confirm {
                        self.status_banner = Some(
                            self.lang()
                                .t(
                                    "Le due passphrase non coincidono. Riprova.",
                                    "Passphrases do not match. Please try again.",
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
                        self.lang()
                            .t(
                                "Inserisci sia la Master Passphrase attuale che quella nuova.",
                                "Enter both current and new Master Passphrase.",
                            )
                            .into(),
                    );
                    return Task::none();
                }
                if new_pw != conf {
                    self.status_banner = Some(
                        self.lang()
                            .t(
                                "La nuova passphrase e la conferma non coincidono.",
                                "New passphrase and confirmation do not match.",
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
                        self.lang()
                            .t(
                                "Inserisci prima la Master Passphrase attuale nel campo sopra (o caricala da file) per eliminarla.",
                                "Enter the current Master Passphrase above (or load keyfile) before deleting it.",
                            )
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
                        self.lang()
                            .t(
                                "Inserisci la Master Passphrase o caricala da file .txt.",
                                "Enter Master Passphrase or load from .txt file.",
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
            Message::VaultAutoLockSelected(preset) => {
                self.settings.vault_auto_lock_minutes = preset.0;
                self.send_ipc(IpcRequest::UpdateSettings {
                    settings: self.settings.clone(),
                })
            }
            Message::VaultLockWithScreenToggled(enabled) => {
                self.settings.vault_lock_with_screen = enabled;
                self.send_ipc(IpcRequest::UpdateSettings {
                    settings: self.settings.clone(),
                })
            }
            Message::PrivacyToggleReveal => {
                if self.privacy_unlocked {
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
                    None => self
                        .lang()
                        .t(
                            "Operazione Privacy/Vault completata.",
                            "Privacy/Vault operation completed.",
                        )
                        .into(),
                });
                Task::none()
            }
            Message::PrivacyActionDone(Err(e)) => {
                self.status_banner = Some(format!("Privacy/Vault: {e}"));
                Task::none()
            }
        }
    }

    fn lang(&self) -> ResolvedLang {
        ResolvedLang::from_setting(self.settings.language)
    }

    pub fn view(&self, _id: window::Id) -> Element<'_, Message> {
        let l = self.lang();
        let current_preset = SPEED_PRESETS
            .iter()
            .copied()
            .find(|p| p.bps == self.settings.speed_limit_bps)
            .unwrap_or(SPEED_PRESETS[0]);

        let dl_tab_label = format!(
            "{} ({})",
            l.t("Download", "Downloads"),
            self.downloads.len()
        );
        let grab_tab_label = if self.grabber_items.is_empty() {
            "LinkGrabber".to_string()
        } else {
            format!("LinkGrabber ({})", self.grabber_items.len())
        };

        let mut toolbar = row![
            button(text(dl_tab_label).size(14))
                .on_press(Message::SelectTab(ActiveTab::Downloads))
                .padding([7, 14]),
            button(text(grab_tab_label).size(14))
                .on_press(Message::SelectTab(ActiveTab::LinkGrabber))
                .padding([7, 14]),
        ]
        .spacing(7)
        .align_y(Alignment::Center);

        if !self.vault_items.is_empty() || self.settings.privacy.mode != PrivacyMode::Off {
            let vault_label = if self.vault_items.is_empty() {
                "Vault".to_string()
            } else {
                format!("Vault ({})", self.vault_items.len())
            };
            toolbar = toolbar.push(
                button(text(vault_label).size(14))
                    .on_press(Message::SelectTab(ActiveTab::Vault))
                    .padding([7, 12]),
            );
        }

        toolbar = toolbar
            .push(
                button(text("+ URL").size(14))
                    .on_press(Message::OpenAddUrlModal)
                    .padding([7, 12]),
            )
            .push(
                button(text(l.t("Riprendi", "Resume")).size(13))
                    .on_press(Message::ResumeAll)
                    .padding([7, 10]),
            )
            .push(
                button(text(l.t("Pausa", "Pause")).size(13))
                    .on_press(Message::PauseAll)
                    .padding([7, 10]),
            )
            .push(Space::with_width(Length::Fill))
            .push(text(l.t("Limite:", "Limit:")).size(13))
            .push(
                pick_list(
                    SPEED_PRESETS,
                    Some(current_preset),
                    Message::SpeedPresetSelected,
                )
                .padding([5, 10]),
            )
            .push(
                button(text(l.t("Impostazioni", "Settings")).size(13))
                    .on_press(Message::ToggleSettings)
                    .padding([7, 10]),
            )
            .push(
                button(text(l.t("Esci", "Quit")).size(13))
                    .on_press(Message::QuitApp)
                    .padding([7, 10]),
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

        // Main central area: Settings takes the full area cleanly with its own internal scroll,
        // so fields and labels are never vertically squished or clipped!
        if self.show_settings {
            body = body.push(self.view_settings_panel());
        } else {
            if let Some(draft) = &self.active_confirm {
                body = body.push(self.view_confirm_dialog(draft));
            } else if self.show_add_url {
                body = body.push(self.view_add_url_panel());
            } else if let Some(draft) = &self.update_link_draft {
                body = body.push(self.view_update_link_panel(draft));
            }

            // Active Tab content
            match self.active_tab {
                ActiveTab::Downloads => {
                    body = body.push(self.view_downloads_tab());
                }
                ActiveTab::LinkGrabber => {
                    body = body.push(self.view_linkgrabber_tab());
                }
                ActiveTab::Vault => {
                    body = body.push(self.view_vault_tab());
                }
            }
        }

        // Bottom status bar with live free disk space
        let post_choice = PostQueueChoice::from_core(self.post_queue_action);
        let free_label =
            cachyall_core::config::free_space_bytes(&self.settings.default_download_dir)
                .map(|b| format!("{}: {}", l.t("Liberi", "Free"), format_bytes(b)))
                .unwrap_or_default();
        let status_bar = row![
            text(format!(
                "{}: {}/s",
                l.t("Velocità", "Speed"),
                format_bytes(self.total_speed_bps)
            ))
            .size(13),
            text("•").size(13),
            text(format!(
                "{}: {}",
                l.t("Attivi", "Active"),
                self.downloads.len()
            ))
            .size(13),
            text("•").size(13),
            text(free_label)
                .size(12)
                .color(Color::from_rgb(0.6, 0.72, 0.76)),
            Space::with_width(Length::Fill),
            text(l.t("A fine coda:", "After queue:"))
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
        if self.settings.privacy.mode != PrivacyMode::Off {
            let mode_txt = match self.settings.privacy.mode {
                PrivacyMode::Discreet => "Privacy A1 — Discreto",
                PrivacyMode::VaultNames => "Privacy A2 — Vault Nomi",
                PrivacyMode::VaultEncrypted => "Total Privacy B — Vault Cifrato AES-256",
                PrivacyMode::Off => "",
            };
            let mut pbar = row![
                text(format!(
                    "{}  •  {}",
                    mode_txt,
                    if self.privacy_unlocked {
                        "Sessione sbloccata"
                    } else {
                        "Sessione bloccata"
                    }
                ))
                .size(12)
                .color(if self.privacy_unlocked {
                    Color::from_rgb(0.45, 0.9, 0.7)
                } else {
                    Color::from_rgb(1.0, 0.72, 0.42)
                }),
                Space::with_width(Length::Fill),
            ]
            .spacing(8)
            .align_y(Alignment::Center);

            if self.privacy_unlocked {
                pbar = pbar
                    .push(
                        button(
                            text(if self.privacy_reveal_names {
                                "Nascondi nomi"
                            } else {
                                "Mostra nomi"
                            })
                            .size(11),
                        )
                        .on_press(Message::PrivacyToggleReveal)
                        .padding([4, 9]),
                    )
                    .push(
                        button(text("Blocca sessione").size(11))
                            .on_press(Message::PrivacyLockSession)
                            .padding([4, 9]),
                    );
            } else {
                pbar = pbar.push(
                    button(text("Sblocca nel Vault").size(11))
                        .on_press(Message::SelectTab(ActiveTab::Vault))
                        .padding([4, 9]),
                );
            }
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
                        self.lang().t("download in errore", "failed download(s)")
                    ))
                    .size(13)
                    .color(Color::from_rgb(1.0, 0.62, 0.52)),
                    Space::with_width(Length::Fill),
                    button(
                        text(
                            self.lang()
                                .t("Riprova tutti gli errori", "Retry all errors")
                        )
                        .size(12)
                    )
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
                        text("Nessun download attivo o parziale").size(18),
                        text("Clicca '+ URL', usa 'LinkGrabber' per playlist/link multipli, oppure scarica da Brave.")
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
                        text("Completati in questa sessione (non salvati su disco)")
                            .size(13)
                            .color(Color::from_rgb(0.6, 0.85, 0.7)),
                        Space::with_width(Length::Fill),
                        button(text("Pulisci lista").size(12))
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
                                button(text("Apri cartella").size(12))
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

    fn view_linkgrabber_tab(&self) -> Element<'_, Message> {
        let analyze_btn = if self.grabber_busy {
            button(text("Analisi...").size(14)).padding([7, 14])
        } else {
            button(text("Analizza link").size(14))
                .on_press(Message::GrabberAnalyze)
                .padding([7, 14])
        };

        let formats: Vec<String> = if self.grabber_media_mode.is_video() {
            VIDEO_FORMATS.iter().map(|s| s.to_string()).collect()
        } else {
            AUDIO_FORMATS.iter().map(|s| s.to_string()).collect()
        };

        let mut media_bar = row![
            text("Media:").size(13),
            pick_list(
                MEDIA_MODES,
                Some(self.grabber_media_mode),
                Message::GrabberMediaModeChanged
            )
            .padding([5, 8]),
        ]
        .spacing(8)
        .align_y(Alignment::Center);

        if self.grabber_media_mode.is_video() {
            media_bar = media_bar.push(
                pick_list(
                    default_quality_presets(),
                    Some(self.grabber_quality.clone()),
                    Message::GrabberQualityChanged,
                )
                .padding([5, 8]),
            );
        }

        if self.grabber_media_mode.needs_format() {
            media_bar = media_bar.push(
                pick_list(
                    formats,
                    Some(self.grabber_format.clone()),
                    Message::GrabberFormatChanged,
                )
                .padding([5, 8]),
            );
        }

        if self.grabber_media_mode.has_subtitles() {
            media_bar = media_bar.push(
                pick_list(
                    SUB_LANG_PRESETS,
                    Some(self.grabber_sub_lang),
                    Message::GrabberSubLangChanged,
                )
                .padding([5, 8]),
            );
        }

        let mut col = column![
            row![
                text_input(
                    self.lang().t(
                        "Incolla uno o più URL (separati da spazio) o una playlist YouTube...",
                        "Paste one or more URLs (space-separated) or a YouTube playlist...",
                    ),
                    &self.grabber_input
                )
                .on_input(Message::GrabberInputChanged)
                .on_submit(Message::GrabberAnalyze)
                .padding(7),
                analyze_btn,
                button(text(self.lang().t("Importa .txt", "Import .txt")).size(13))
                    .on_press(Message::GrabberImportTxt)
                    .padding([7, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
            row![
                text("Destinazione:").size(13),
                text_input("", &self.grabber_dest_dir)
                    .on_input(Message::GrabberDestChanged)
                    .padding(6),
                button(text("Sfoglia...").size(13))
                    .on_press(Message::BrowseFolder(FolderPickTarget::GrabberDest))
                    .padding([6, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
            media_bar,
            row![
                checkbox("Metadati + Copertina", self.grabber_embed_metadata)
                    .on_toggle(Message::GrabberEmbedMetadataToggled),
                checkbox("SponsorBlock", self.grabber_sponsorblock)
                    .on_toggle(Message::GrabberSponsorBlockToggled),
                checkbox(
                    self.lang()
                        .t("Sottocartella playlist", "Playlist subfolder"),
                    self.grabber_playlist_subfolder
                )
                .on_toggle(Message::GrabberPlaylistSubfolderToggled),
                text(self.lang().t("Prefisso:", "Prefix:")).size(12),
                pick_list(
                    PREFIX_CHOICES,
                    Some(self.grabber_prefix),
                    Message::GrabberPrefixSelected
                )
                .padding([4, 8]),
            ]
            .spacing(8)
            .align_y(Alignment::Center),
            row![
                text_input(
                    self.lang()
                        .t("Filtra per titolo o URL...", "Filter by title or URL..."),
                    &self.grabber_filter
                )
                .on_input(Message::GrabberFilterChanged)
                .width(Length::Fixed(230.0))
                .padding(5),
                button(text(self.lang().t("Tutti", "All")).size(12))
                    .on_press(Message::GrabberSelectAll(true))
                    .padding([5, 10]),
                button(text(self.lang().t("Nessuno", "None")).size(12))
                    .on_press(Message::GrabberSelectAll(false))
                    .padding([5, 10]),
                Space::with_width(Length::Fill),
                button(text(self.lang().t("Scarica selezionati", "Download selected")).size(13))
                    .on_press(Message::GrabberStartSelected {
                        start_immediately: true
                    })
                    .padding([6, 12]),
                button(text(self.lang().t("Aggiungi in pausa", "Add paused")).size(13))
                    .on_press(Message::GrabberStartSelected {
                        start_immediately: false
                    })
                    .padding([6, 10]),
                button(text(self.lang().t("Pulisci", "Clear")).size(13))
                    .on_press(Message::GrabberClear)
                    .padding([6, 10]),
            ]
            .spacing(6)
            .align_y(Alignment::Center),
        ]
        .spacing(8);

        let filter_q = self.grabber_filter.trim().to_ascii_lowercase();
        let mut items_col = column![].spacing(6);
        if self.grabber_items.is_empty() {
            items_col = items_col.push(
                container(
                    text("Incolla qui link diretti o playlist YouTube/video per analizzarli prima di scaricarli.")
                        .size(13)
                        .color(Color::from_rgb(0.65, 0.68, 0.74)),
                )
                .padding(30)
                .center_x(Length::Fill),
            );
        } else {
            for item in &self.grabber_items {
                if !filter_q.is_empty()
                    && !item.filename.to_ascii_lowercase().contains(&filter_q)
                    && !item.url.to_ascii_lowercase().contains(&filter_q)
                {
                    continue;
                }
                let badge = if item.is_media {
                    "[VIDEO/AUDIO]"
                } else {
                    "[HTTP]"
                };
                let meta = if let Some(sz) = item.total_size {
                    format_bytes(sz)
                } else if let Some(dur) = item.duration_secs {
                    format!("Durata {}", format_duration(dur))
                } else {
                    "Pronto".into()
                };
                let id = item.id;
                items_col = items_col.push(
                    container(
                        row![
                            checkbox("", item.selected)
                                .on_toggle(move |v| Message::GrabberToggleItem(id, v)),
                            text(badge).size(11).color(if item.is_media {
                                Color::from_rgb(0.45, 0.9, 0.7)
                            } else {
                                Color::from_rgb(0.55, 0.78, 1.0)
                            }),
                            column![
                                text(&item.filename).size(14),
                                text(truncate_url(&item.url, 92))
                                    .size(11)
                                    .color(Color::from_rgb(0.55, 0.6, 0.68)),
                            ]
                            .spacing(2)
                            .width(Length::Fill),
                            text(meta).size(12).color(Color::from_rgb(0.75, 0.8, 0.85)),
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

        col = col.push(scrollable(items_col).height(Length::Fill));
        col.height(Length::Fill).into()
    }

    fn view_vault_tab(&self) -> Element<'_, Message> {
        let mut col = column![].spacing(10);

        // Session unlock/lock bar
        if !self.privacy_unlocked {
            let mut unlock_row = row![
                text("Master Passphrase:").size(13),
                text_input(
                    "Inserisci passphrase o carica file .txt...",
                    &self.privacy_passphrase_input
                )
                .secure(true)
                .on_input(Message::PrivacyPassphraseChanged)
                .on_submit(Message::PrivacyUnlockSession)
                .padding(6),
                button(text("Carica file chiave...").size(12))
                    .on_press(Message::PrivacyPickKeyfile(KeyfileTarget::MainPassphrase))
                    .padding([6, 10]),
                button(text("Sblocca sessione").size(13))
                    .on_press(Message::PrivacyUnlockSession)
                    .padding([6, 12]),
            ]
            .spacing(8)
            .align_y(Alignment::Center);

            if self.settings.privacy.master_salt.is_none() {
                unlock_row = row![
                    text("Nessuna Master Passphrase configurata. Apri Impostazioni → Privacy per attivarla.")
                        .size(13)
                        .color(Color::from_rgb(0.75, 0.78, 0.85)),
                    Space::with_width(Length::Fill),
                    button(text("Apri Privacy").size(12))
                        .on_press(Message::ToggleSettings)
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
                text("Sessione Privacy sbloccata in RAM")
                    .size(13)
                    .color(Color::from_rgb(0.45, 0.9, 0.7)),
                Space::with_width(Length::Fill),
            ]
            .spacing(8)
            .align_y(Alignment::Center);

            if master_count > 0 {
                bar = bar.push(
                    button(text(format!("Sblocca tutti ({master_count})")).size(12))
                        .on_press(Message::VaultUnlockAll)
                        .padding([6, 12]),
                );
            }
            bar = bar.push(
                button(text("Blocca sessione").size(12))
                    .on_press(Message::PrivacyLockSession)
                    .padding([6, 12]),
            );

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
                        text("Il Vault è vuoto").size(16),
                        text("I file scaricati in modalità A2 (Vault Nomi) o B (Total Privacy) appariranno qui finché non li sblocchi.")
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
                    "[CIFRATO AES-256]"
                } else {
                    "[NOME ANONIMO]"
                };
                let key_badge = if item.uses_file_password {
                    "[Password dedicata]"
                } else {
                    "[Master]"
                };
                let title = match &item.decrypted_name {
                    Some(real) => format!("{}  →  {}", item.vault_filename, real),
                    None => item.vault_filename.clone(),
                };

                let mut actions = row![].spacing(6).align_y(Alignment::Center);
                if item.uses_file_password {
                    let pw_val = self
                        .vault_item_passwords
                        .get(&id)
                        .map(String::as_str)
                        .unwrap_or("");
                    actions = actions.push(
                        text_input("Password file...", pw_val)
                            .secure(true)
                            .on_input(move |s| Message::VaultItemPasswordChanged(id, s))
                            .on_submit(Message::VaultUnlockItem(id))
                            .width(Length::Fixed(160.0))
                            .padding(5),
                    );
                }
                actions = actions
                    .push(
                        button(text("Sblocca e ripristina").size(12))
                            .on_press(Message::VaultUnlockItem(id))
                            .padding([5, 10]),
                    )
                    .push(
                        button(text("Elimina").size(12))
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
                            text(format!(
                                "{}  •  Cartella: {}",
                                format_bytes(item.size_bytes),
                                item.dest_dir.display()
                            ))
                            .size(11)
                            .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(5),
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

    fn view_confirm_dialog<'a>(&'a self, draft: &'a ConfirmDraft) -> Element<'a, Message> {
        let mut content = column![
            text(if draft.is_media {
                "Conferma Download Video / Audio"
            } else {
                "Conferma Download"
            })
            .size(17),
            text(truncate_url(&draft.url, 88))
                .size(12)
                .color(Color::from_rgb(0.6, 0.75, 0.95)),
        ]
        .spacing(10);

        if draft.is_media {
            if !self.has_ytdlp || !self.has_ffmpeg {
                let missing = match (self.has_ytdlp, self.has_ffmpeg) {
                    (false, false) => "yt-dlp & ffmpeg",
                    (false, true) => "yt-dlp",
                    (true, false) => "ffmpeg",
                    (true, true) => "",
                };
                content = content.push(
                    text(format!(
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
                    info_parts.push(format!("Durata: {}", format_duration(dur)));
                }
                if !mp.available_heights.is_empty() {
                    let max_h = mp.available_heights[0];
                    info_parts.push(format!("Max rilevata: {max_h}p"));
                }
                if mp.is_playlist {
                    info_parts.push(format!("Playlist ({} elementi)", mp.entries.len()));
                }
            } else {
                info_parts.push("Stream media rilevato (yt-dlp + ffmpeg)".into());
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
                text("Modalità:").size(13).width(Length::Fixed(105.0)),
                pick_list(
                    MEDIA_MODES,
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

            content = content.push(media_row).push(
                row![
                    checkbox("Metadati + Copertina", draft.embed_metadata)
                        .on_toggle(Message::ConfirmEmbedMetadataToggled),
                    checkbox("SponsorBlock", draft.sponsorblock_remove)
                        .on_toggle(Message::ConfirmSponsorBlockToggled),
                    checkbox(
                        self.lang()
                            .t("Prefisso data (YYYY-MM-DD)", "Date prefix (YYYY-MM-DD)"),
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
        } else {
            let size_info = match draft.probe.as_ref().and_then(|p| p.total_size) {
                Some(sz) => format_bytes(sz),
                None => "Dimensione sconosciuta".into(),
            };
            let resume_badge = match draft.probe.as_ref().map(|p| p.supports_ranges) {
                Some(true) => "Resume: Supportato (multi-connessione)",
                Some(false) => "Resume: Non dichiarato dal server",
                None => "Resume: In verifica all'avvio",
            };
            content = content.push(
                text(format!("{size_info}  •  {resume_badge}"))
                    .size(13)
                    .color(Color::from_rgb(0.55, 0.9, 0.75)),
            );
        }

        content = content
            .push(
                row![
                    text("Nome file:").size(13).width(Length::Fixed(105.0)),
                    text_input("nome_file.ext", &draft.filename)
                        .on_input(Message::ConfirmFilenameChanged)
                        .padding(6),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            )
            .push(
                row![
                    text("Destinazione:").size(13).width(Length::Fixed(105.0)),
                    text_input("/home/user/Downloads", &draft.dest_dir)
                        .on_input(Message::ConfirmDestChanged)
                        .padding(6),
                    button(text("Sfoglia...").size(13))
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
                    text_input("Opzionale (SHA256 o MD5)", &draft.checksum)
                        .on_input(Message::ConfirmChecksumChanged)
                        .padding(6),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            );
        }

        if self.settings.privacy.mode == PrivacyMode::VaultEncrypted {
            content = content.push(
                row![
                    text("Password file:").size(13).width(Length::Fixed(105.0)),
                    text_input(
                        "Opzionale (vuoto = usa Master Passphrase)",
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
            button(text("Scarica ora").size(14))
                .on_press(Message::ConfirmSubmit {
                    start_immediately: true
                })
                .padding([7, 16]),
            button(text("Aggiungi in pausa").size(14))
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
                button(text("Apri playlist in LinkGrabber").size(13))
                    .on_press(Message::ConfirmSendPlaylistToGrabber)
                    .padding([7, 12]),
            );
        }

        btn_row = btn_row.push(Space::with_width(Length::Fill)).push(
            button(text("Annulla").size(14))
                .on_press(Message::ConfirmCancel)
                .padding([7, 14]),
        );

        content = content.push(btn_row);

        container(scrollable(content.padding(4)))
            .padding(12)
            .width(Length::Fill)
            .max_height(360)
            .style(modal_style)
            .into()
    }

    fn view_add_url_panel(&self) -> Element<'_, Message> {
        let submit_btn = if self.probing_manual {
            button(text("Analisi in corso...").size(14)).padding([7, 14])
        } else {
            button(text("Analizza & Conferma").size(14))
                .on_press(Message::ProbeManualUrl)
                .padding([7, 14])
        };

        container(
            column![
                text("Aggiungi nuovo URL (file diretto o video YouTube/HLS)").size(16),
                row![
                    text_input("https://...", &self.add_url_input)
                        .on_input(Message::AddUrlInputChanged)
                        .on_submit(Message::ProbeManualUrl)
                        .padding(7),
                    submit_btn,
                    button(text("Chiudi").size(14))
                        .on_press(Message::CloseAddUrlModal)
                        .padding([7, 12]),
                ]
                .spacing(8)
                .align_y(Alignment::Center),
            ]
            .spacing(8),
        )
        .padding(14)
        .width(Length::Fill)
        .style(modal_style)
        .into()
    }

    fn view_update_link_panel<'a>(&'a self, draft: &'a UpdateLinkDraft) -> Element<'a, Message> {
        container(
            column![
                text(format!("Aggiorna link scaduto per: {}", draft.filename)).size(15),
                text("I byte già scaricati nel file .part verranno mantenuti.")
                    .size(12)
                    .color(Color::from_rgb(0.65, 0.85, 0.7)),
                row![
                    text_input("Incolla il nuovo URL valido...", &draft.new_url)
                        .on_input(Message::UpdateLinkInputChanged)
                        .on_submit(Message::SubmitUpdateLink)
                        .padding(7),
                    button(text("Aggiorna e Riprendi").size(14))
                        .on_press(Message::SubmitUpdateLink)
                        .padding([7, 14]),
                    button(text("Annulla").size(14))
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
            text("Impostazioni").size(16),
            Space::with_width(Length::Fixed(16.0)),
            button(
                text(if self.settings_tab == SettingsTab::Folders {
                    "• Cartelle"
                } else {
                    "Cartelle"
                })
                .size(13),
            )
            .on_press(Message::SelectSettingsTab(SettingsTab::Folders))
            .padding([5, 12]),
            button(
                text(if self.settings_tab == SettingsTab::Network {
                    "• Download & Rete"
                } else {
                    "Download & Rete"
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
                    "• Aspetto"
                } else {
                    "Aspetto"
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
                            text("Cartella .part:").size(13).width(Length::Fixed(190.0)),
                            text_input("", &self.settings_partials_input)
                                .on_input(Message::SettingsPartialsChanged)
                                .padding(6),
                            button(text("Sfoglia...").size(13))
                                .on_press(Message::BrowseFolder(FolderPickTarget::SettingsPartials))
                                .padding([6, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text("Cartella generica (Catch-All):")
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input("", &self.settings_default_dest_input)
                                .on_input(Message::SettingsDefaultDestChanged)
                                .padding(6),
                            button(text("Sfoglia...").size(13))
                                .on_press(Message::BrowseFolder(
                                    FolderPickTarget::SettingsDefaultDest
                                ))
                                .padding([6, 12]),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        text("Cartelle specifiche per tipologia (lascia vuoto per usare la cartella Catch-All):")
                            .size(12)
                            .color(Color::from_rgb(0.65, 0.72, 0.8)),
                    );

                for (idx, (name, exts, dest)) in self.settings_category_inputs.iter().enumerate() {
                    tab_body = tab_body.push(
                        row![
                            column![
                                text(name).size(13),
                                text(exts).size(10).color(Color::from_rgb(0.55, 0.6, 0.68)),
                            ]
                            .width(Length::Fixed(190.0)),
                            text_input("Usa cartella Catch-All", dest)
                                .on_input(move |s| Message::SettingsCategoryDestChanged(idx, s))
                                .padding(5),
                            button(text("Sfoglia...").size(12))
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
                        text(self.lang().t("Se il file esiste già:", "If file exists:"))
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
                        row![
                            text(self.lang().t("Download simultanei:", "Max concurrent:"))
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
                            text(self.lang().t("Connessioni per file:", "Connections per file:"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input("6", &self.settings_conns_input)
                                .on_input(Message::SettingsConnsChanged)
                                .width(Length::Fixed(80.0))
                                .padding(6),
                            text("(chunk paralleli con work-stealing, 1–16)")
                                .size(12)
                                .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            text("Proxy HTTP / SOCKS5:")
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            text_input(
                                "es. http://127.0.0.1:8080 (vuoto = connessione diretta)",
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
                            text(self.lang().t("Cookie browser (yt-dlp):", "Browser cookies (yt-dlp):"))
                                .size(13)
                                .width(Length::Fixed(190.0)),
                            pick_list(
                                browsers,
                                Some(self.settings_cookies_browser.clone()),
                                Message::SettingsCookiesBrowserSelected
                            )
                            .padding([5, 10]),
                            text(self.lang().t(
                                "(video privati / limite d'età)",
                                "(login / age-restricted videos)"
                            ))
                            .size(12)
                            .color(Color::from_rgb(0.6, 0.65, 0.72)),
                        ]
                        .spacing(8)
                        .align_y(Alignment::Center),
                    )
                    .push(
                        row![
                            checkbox(
                                self.lang().t(
                                    "Scheduler orario (fascia attiva):",
                                    "Hourly scheduler (active window):"
                                ),
                                self.settings_sched_enabled
                            )
                            .on_toggle(Message::SettingsScheduleEnabledToggled),
                            text(self.lang().t("Dalle", "From")).size(12),
                            text_input("1", &self.settings_sched_start)
                                .on_input(Message::SettingsScheduleStartChanged)
                                .width(Length::Fixed(48.0))
                                .padding(4),
                            text(self.lang().t("alle", "to")).size(12),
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
                            self.lang().t(
                                "Metti in pausa fuori dalla fascia (altrimenti rimuove il limite velocità nella fascia)",
                                "Pause downloads outside window (otherwise lift speed limit inside window)"
                            ),
                            self.settings_sched_pause_outside,
                        )
                        .on_toggle(Message::SettingsSchedulePauseOutsideToggled),
                    )
                    .push(
                        checkbox(
                            self.lang().t(
                                "Monitoraggio appunti (cattura link copiati nel LinkGrabber — commutabile anche dalla systray)",
                                "Clipboard monitor (send copied URLs to LinkGrabber — also toggleable from systray)"
                            ),
                            self.clipboard_watch,
                        )
                        .on_toggle(|_| Message::ToggleClipboardWatch),
                    );
            }
            SettingsTab::Debrid => {
                tab_body = tab_body
                    .push(
                        text(self.lang().t(
                            "Sblocca automaticamente i link dei filehoster (Rapidgator, 1fichier, Mega, MediaFire, Nitroflare, Turbobit, ecc.) a piena banda e con resume.",
                            "Automatically unlocks filehoster links (Rapidgator, 1fichier, Mega, MediaFire, Nitroflare, Turbobit, etc.) at full speed with resume."
                        ))
                        .size(12)
                        .color(Color::from_rgb(0.65, 0.72, 0.8)),
                    )
                    .push(
                        row![
                            text("Provider Debrid:")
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
                            text_input("Incolla API Key...", &self.settings_debrid_api_key)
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
                                        "Opzionale, es. Authorization: Bearer {key}",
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
                                    text("Campo JSON link:")
                                        .size(13)
                                        .width(Length::Fixed(190.0)),
                                    text_input(
                                        "Opzionale (auto), es. data.link o download",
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
                    "Non configurata"
                } else if self.privacy_unlocked {
                    "Sbloccata in RAM"
                } else {
                    "Bloccata"
                };

                tab_body = tab_body
                    .push(
                        text(format!(
                            "Stato attuale: {}  •  Sessione: {}  •  Elementi nel Vault: {}",
                            current_mode_str,
                            session_str,
                            self.vault_items.len()
                        ))
                        .size(13)
                        .color(Color::from_rgb(0.55, 0.88, 0.78)),
                    )
                    .push(
                        row![
                            text("Modalità Privacy:")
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
                                "Imposta Master:"
                            })
                            .size(13)
                            .width(Length::Fixed(160.0)),
                            text_input(
                                if has_master {
                                    "Inserisci Master Passphrase per confermare..."
                                } else {
                                    "Scegli una nuova Master Passphrase..."
                                },
                                &self.privacy_passphrase_input
                            )
                            .secure(true)
                            .on_input(Message::PrivacyPassphraseChanged)
                            .on_submit(Message::PrivacyApplyMode)
                            .padding(6),
                            button(text("Carica file chiave...").size(12))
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
                            text("Conferma Master:")
                                .size(13)
                                .width(Length::Fixed(160.0)),
                            text_input(
                                "Ripeti la Master Passphrase per conferma...",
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
                    button(text("Applica modalità Privacy").size(13))
                        .on_press(Message::PrivacyApplyMode)
                        .padding([6, 14]),
                ]
                .spacing(8)
                .align_y(Alignment::Center);

                if has_master {
                    if self.privacy_unlocked {
                        action_row = action_row.push(
                            button(text("Blocca sessione (azzera RAM)").size(12))
                                .on_press(Message::PrivacyLockSession)
                                .padding([6, 12]),
                        );
                    } else {
                        action_row = action_row.push(
                            button(text("Sblocca sessione").size(12))
                                .on_press(Message::PrivacyUnlockSession)
                                .padding([6, 12]),
                        );
                    }
                    action_row = action_row
                        .push(
                            button(
                                text(if self.privacy_show_change_master {
                                    "Chiudi cambio Master"
                                } else {
                                    "Cambia Master"
                                })
                                .size(12),
                            )
                            .on_press(Message::PrivacyToggleChangeMaster)
                            .padding([6, 12]),
                        )
                        .push(
                            button(text("Elimina Master").size(12))
                                .on_press(Message::PrivacyRequestResetMaster)
                                .padding([6, 12]),
                        );
                }
                tab_body = tab_body.push(action_row);

                if has_master {
                    tab_body = tab_body.push(
                        row![
                            text(self.lang().t("Blocco automatico:", "Automatic lock:"))
                                .size(13)
                                .width(Length::Fixed(160.0)),
                            pick_list(
                                AUTO_LOCK_PRESETS,
                                Some(AutoLockPreset(self.settings.vault_auto_lock_minutes)),
                                Message::VaultAutoLockSelected
                            )
                            .padding([5, 10]),
                            checkbox(
                                self.lang().t(
                                    "Anche quando blocchi lo schermo",
                                    "Also when you lock the screen"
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
                        format!(
                            "Attenzione: ci sono {master_vault_count} file nel Vault protetti con la Master. Eliminando la Master verranno prima sbloccati e ripristinati tutti, e la Privacy verrà disattivata."
                        )
                    } else {
                        "Confermi di voler eliminare la Master Passphrase? La modalità Privacy verrà disattivata e potrai impostarne una nuova da zero in futuro.".into()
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
                                            "Sblocca Vault ed elimina Master"
                                        } else {
                                            "Conferma elimina Master"
                                        })
                                        .size(12),
                                    )
                                    .on_press(Message::PrivacyConfirmResetMaster {
                                        unlock_all: master_vault_count > 0
                                    })
                                    .padding([6, 12]),
                                    button(text("Annulla").size(12))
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
                                text("Cambia Master Passphrase (tutti i file nel Vault protetti con Master verranno ri-cifrati automaticamente):")
                                    .size(12)
                                    .color(Color::from_rgb(0.75, 0.85, 0.95)),
                                row![
                                    text("Passphrase attuale:")
                                        .size(12)
                                        .width(Length::Fixed(150.0)),
                                    text_input("Master attuale...", &self.privacy_change_current_input)
                                        .secure(true)
                                        .on_input(Message::PrivacyChangeCurrentChanged)
                                        .padding(6),
                                    button(text("Carica file chiave...").size(11))
                                        .on_press(Message::PrivacyPickKeyfile(KeyfileTarget::ChangeCurrent))
                                        .padding([5, 9]),
                                ]
                                .spacing(8)
                                .align_y(Alignment::Center),
                                row![
                                    text("Nuova passphrase:")
                                        .size(12)
                                        .width(Length::Fixed(150.0)),
                                    text_input("Nuova Master...", &self.privacy_change_new_input)
                                        .secure(true)
                                        .on_input(Message::PrivacyChangeNewChanged)
                                        .padding(6),
                                    button(text("Carica file chiave...").size(11))
                                        .on_press(Message::PrivacyPickKeyfile(KeyfileTarget::ChangeNew))
                                        .padding([5, 9]),
                                ]
                                .spacing(8)
                                .align_y(Alignment::Center),
                                row![
                                    text("Conferma nuova:")
                                        .size(12)
                                        .width(Length::Fixed(150.0)),
                                    text_input("Ripeti nuova Master...", &self.privacy_change_confirm_input)
                                        .secure(true)
                                        .on_input(Message::PrivacyChangeConfirmChanged)
                                        .on_submit(Message::PrivacySubmitChangeMaster)
                                        .padding(6),
                                ]
                                .spacing(8)
                                .align_y(Alignment::Center),
                                row![
                                    button(text("Salva nuova Master Passphrase").size(12))
                                        .on_press(Message::PrivacySubmitChangeMaster)
                                        .padding([6, 12]),
                                    button(text("Annulla").size(12))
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
                                text(format!(
                                    "Ci sono {} elementi bloccati nel Vault. Come vuoi procedere disattivando la modalità Privacy?",
                                    self.vault_items.len()
                                ))
                                .size(13)
                                .color(Color::from_rgb(1.0, 0.78, 0.45)),
                                row![
                                    button(text("Sblocca e ripristina tutto (con Master)").size(12))
                                        .on_press(Message::PrivacyConfirmDisable { unlock_all: true })
                                        .padding([6, 12]),
                                    button(text("Conserva i Vault bloccati").size(12))
                                        .on_press(Message::PrivacyConfirmDisable { unlock_all: false })
                                        .padding([6, 12]),
                                    button(text("Annulla").size(12))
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
                        "• A1 (Discreto): maschera nomi in UI e notifiche KDE; ripristina il nome reale al completamento.\n\
                         • A2 (Vault Nomi): i file completati restano anonimi (ca_*.dat) finché non li sblocchi dal tab Vault.\n\
                         • B (Total Privacy): cifra anche il contenuto in streaming AES-256-GCM (.cachyvault), con Master Passphrase (o file .txt) oppure password dedicata per singolo file.\n\
                         • Sicurezza: la passphrase non viene mai salvata su disco; la chiave resta solo in RAM fino a 'Blocca sessione' o 'Esci'."
                    )
                    .size(11)
                    .color(Color::from_rgb(0.62, 0.68, 0.76)),
                );
            }
            SettingsTab::Appearance => {
                tab_body = tab_body
                    .push(
                        row![
                            text(self.lang().t("Lingua / Language:", "Language / Lingua:"))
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
                            text(self.lang().t("Tema interfaccia:", "Interface theme:"))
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
                        text(self.lang().t(
                            "Privacy: CachyAll non salva la cronologia dei download completati o annullati (solo parziali e in coda).",
                            "Privacy: CachyAll stores zero history for completed or cancelled downloads (partials and queued only)."
                        ))
                        .size(12)
                        .color(Color::from_rgb(0.6, 0.65, 0.72)),
                    )
                    .push(
                        text(self.lang().t(
                            "Avvio: nessun autostart al boot. Chiudere con X riduce nella tray KDE; 'Esci' arresta anche il daemon.",
                            "Lifecycle: no boot autostart. Closing with X minimizes to KDE tray; 'Quit' also stops the daemon."
                        ))
                        .size(12)
                        .color(Color::from_rgb(0.6, 0.65, 0.72)),
                    )
                    .push(
                        text(format!(
                            "Diagnostica: yt-dlp ({})  •  ffmpeg ({})",
                            self.ytdlp_version_label, self.ffmpeg_version_label
                        ))
                        .size(12)
                        .color(Color::from_rgb(0.55, 0.85, 0.75)),
                    );
            }
            SettingsTab::Mcp => {
                let snippet = mcp_config_snippet();
                tab_body = tab_body
                    .push(
                        text(self.lang().t(
                            "Ponte AI nativo via Model Context Protocol (MCP stdio — 0 MB di RAM a riposo).",
                            "Native AI bridge via Model Context Protocol (MCP stdio — 0 MB RAM when idle)."
                        ))
                        .size(13),
                    )
                    .push(
                        text(self.lang().t(
                            "Incolla questa configurazione nel tuo client AI (Antigravity, Claude Desktop, Cursor, Gemini CLI, Claude Code):",
                            "Paste this configuration into your AI client (Antigravity, Claude Desktop, Cursor, Gemini CLI, Claude Code):"
                        ))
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
                                text(self.lang().t(
                                    "Copia configurazione JSON",
                                    "Copy JSON configuration"
                                ))
                                .size(13)
                            )
                            .on_press(Message::CopyMcpConfig)
                            .padding([6, 14]),
                            text(self.lang().t(
                                "Tool esposti: list_downloads, add_download, grab_links, pause/resume/cancel, set_speed_limit",
                                "Exposed tools: list_downloads, add_download, grab_links, pause/resume/cancel, set_speed_limit"
                            ))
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
            button(text("Annulla").size(13))
                .on_press(Message::CloseSettings)
                .padding([7, 14]),
            button(text("Salva impostazioni").size(13))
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
            DownloadStatus::Queued => "In coda",
            DownloadStatus::Probing => "Verifica...",
            DownloadStatus::Downloading => "In scaricamento",
            DownloadStatus::Paused => "In pausa",
            DownloadStatus::Finalizing => "Finalizzazione / merge...",
            DownloadStatus::Completed => "Completato",
            DownloadStatus::Error => "Errore",
            DownloadStatus::LinkExpired => "Link scaduto",
            DownloadStatus::WaitingVault => "In attesa del vault",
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

        let speed_eta = if dl.status == DownloadStatus::Downloading {
            let eta = dl
                .eta_secs
                .map(format_duration)
                .unwrap_or_else(|| "--".into());
            if dl.kind == DownloadKind::Media {
                format!(
                    "{}/s  •  ETA {}  •  yt-dlp",
                    format_bytes(dl.speed_bps),
                    eta
                )
            } else {
                format!(
                    "{}/s  •  ETA {}  •  {} conn",
                    format_bytes(dl.speed_bps),
                    eta,
                    dl.active_chunks.max(1)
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
                    button(text("Pausa").size(12))
                        .on_press(Message::PauseDownload(dl.id))
                        .padding([5, 10]),
                );
                if let Some(mount) = &dl.vault_mount {
                    actions = actions.push(
                        button(
                            text(
                                self.lang()
                                    .t("Pausa e libera il vault", "Pause and free the vault"),
                            )
                            .size(12),
                        )
                        .on_press(Message::ReleaseVault(mount.clone()))
                        .padding([5, 10]),
                    );
                }
            }
            DownloadStatus::Paused | DownloadStatus::Error | DownloadStatus::WaitingVault => {
                actions = actions.push(
                    button(text("Riprendi").size(12))
                        .on_press(Message::ResumeDownload(dl.id))
                        .padding([5, 10]),
                );
            }
            DownloadStatus::LinkExpired => {
                actions = actions.push(
                    button(text("Aggiorna link").size(12))
                        .on_press(Message::OpenUpdateLinkModal(dl.id, dl.filename.clone()))
                        .padding([5, 10]),
                );
            }
            _ => {}
        }

        actions = actions
            .push(
                button(text(self.lang().t("Copia URL", "Copy URL")).size(12))
                    .on_press(Message::CopyDownloadUrl(dl.url.clone()))
                    .padding([5, 9]),
            )
            .push(
                button(text(self.lang().t("Annulla", "Cancel")).size(12))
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

        let is_masked =
            self.settings.privacy.mode != PrivacyMode::Off && !self.privacy_reveal_names;
        let display_filename = if is_masked {
            let short = &dl.id.to_string()[..6];
            format!("Elemento #{short}")
        } else {
            dl.filename.clone()
        };
        let display_dest = if is_masked {
            "[Protetta]".to_string()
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
            text(format!("Destinazione: {display_dest}"))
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
                        self.lang().t(
                            "Password dedicata del file...",
                            "Dedicated file password..."
                        ),
                        pw_val
                    )
                    .secure(true)
                    .on_input(move |s| Message::VaultItemPasswordChanged(id, s))
                    .on_submit(Message::DownloadPasswordSubmit(id))
                    .width(Length::Fixed(240.0))
                    .padding(5),
                    button(
                        text(self.lang().t("Conferma e riprendi", "Confirm and resume")).size(12)
                    )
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

    fn enqueue_confirmation(&mut self, conf: PendingConfirmation) {
        if self.active_confirm.is_none() {
            let q_opts = quality_presets_from_probe(conf.media_probe.as_ref());
            self.active_confirm = Some(ConfirmDraft {
                request_id: Some(conf.request_id),
                url: conf.url,
                filename: conf.suggested_filename,
                dest_dir: conf.dest_dir.to_string_lossy().into_owned(),
                checksum: String::new(),
                headers: conf.headers,
                probe: conf.probe,
                is_media: conf.is_media,
                media_probe: conf.media_probe,
                media_mode: MediaModeChoice::VideoAudio,
                quality: best_quality_preset(),
                quality_options: q_opts,
                format: "mp4".into(),
                sub_lang: SUB_LANG_PRESETS[0],
                embed_metadata: true,
                sponsorblock_remove: false,
                clip_range: String::new(),
                prefix_upload_date: false,
                file_password: String::new(),
            });
        } else {
            let already = self.active_confirm.as_ref().and_then(|d| d.request_id)
                == Some(conf.request_id)
                || self
                    .confirm_queue
                    .iter()
                    .any(|c| c.request_id == conf.request_id);
            if !already {
                self.confirm_queue.push_back(conf);
            }
        }
    }

    fn pop_next_confirmation(&mut self) {
        if let Some(conf) = self.confirm_queue.pop_front() {
            let q_opts = quality_presets_from_probe(conf.media_probe.as_ref());
            self.active_confirm = Some(ConfirmDraft {
                request_id: Some(conf.request_id),
                url: conf.url,
                filename: conf.suggested_filename,
                dest_dir: conf.dest_dir.to_string_lossy().into_owned(),
                checksum: String::new(),
                headers: conf.headers,
                probe: conf.probe,
                is_media: conf.is_media,
                media_probe: conf.media_probe,
                media_mode: MediaModeChoice::VideoAudio,
                quality: best_quality_preset(),
                quality_options: q_opts,
                format: "mp4".into(),
                sub_lang: SUB_LANG_PRESETS[0],
                embed_metadata: true,
                sponsorblock_remove: false,
                clip_range: String::new(),
                prefix_upload_date: false,
                file_password: String::new(),
            });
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
        let lang = self.lang();
        let window_open = self.window_id.is_some();
        let clipboard_watch = self.clipboard_watch;
        let tooltip = self.build_tray_tooltip(lang);
        self.last_tray_tooltip = tooltip.clone();
        self.tray_handle.update(move |tray| {
            tray.lang = lang;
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
        let lang = self.lang();
        let tooltip = self.build_tray_tooltip(lang);
        if tooltip != self.last_tray_tooltip {
            self.last_tray_tooltip = tooltip.clone();
            self.tray_handle.update(move |tray| {
                tray.tooltip_desc = tooltip;
            });
        }
    }

    fn build_tray_tooltip(&self, l: ResolvedLang) -> String {
        if self.downloads.is_empty() {
            return l
                .t(
                    "In attesa — nessun download attivo",
                    "Idle — no active downloads",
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
                l.t("in scaricamento", "downloading")
            ));
            if self.total_speed_bps > 0 {
                parts.push(format!("{}/s", format_bytes(self.total_speed_bps)));
            }
        }
        if queued > 0 {
            parts.push(format!("{} {}", queued, l.t("in coda", "queued")));
        }
        if paused > 0 {
            parts.push(format!("{} {}", paused, l.t("in pausa", "paused")));
        }
        if parts.is_empty() {
            format!(
                "{} {}",
                self.downloads.len(),
                l.t("download in lista", "downloads in list")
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
        .unwrap_or_else(|| "cachyall".to_string());
    format!(
        "{{\n  \"mcpServers\": {{\n    \"cachyall\": {{\n      \"command\": \"{exe_path}\",\n      \"args\": [\"mcp\"]\n    }}\n  }}\n}}"
    )
}

fn main_window_settings() -> window::Settings {
    window::Settings {
        size: Size::new(940.0, 620.0),
        min_size: Some(Size::new(680.0, 420.0)),
        exit_on_close_request: false,
        platform_specific: window::settings::PlatformSpecific {
            application_id: "org.cachyall.CachyAll".to_string(),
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
