use crate::i18n::t;
use crate::models::{CategoryRule, MediaMode, Settings};
use crate::tr;
use anyhow::{Result, bail};
use directories::{BaseDirs, UserDirs};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use url::Url;

/// Central URL validator: accepts only `http://` or `https://` URLs with a valid host.
/// Rejects CLI flag injection (e.g. `-...`), `file://`, `javascript:`, etc.
pub fn validate_http_url(raw: &str) -> Result<Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') {
        bail!(t("Invalid URL", "URL non valido"));
    }
    let parsed =
        Url::parse(trimmed).map_err(|_| anyhow::anyhow!(t("Invalid URL", "URL non valido")))?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => bail!(tr!(
            "Unsupported URL scheme: {other}",
            "Schema URL non supportato: {other}"
        )),
    }
    if parsed.host_str().is_none_or(|h| h.trim().is_empty()) {
        bail!(t("URL without a valid host", "URL privo di host valido"));
    }
    Ok(parsed)
}

#[derive(Debug, Clone)]
pub struct AppPaths {
    pub data_dir: PathBuf,
    pub default_partials_dir: PathBuf,
    pub db_path: PathBuf,
    pub socket_path: PathBuf,
    pub default_download_dir: PathBuf,
    pub default_video_dir: PathBuf,
    pub default_audio_dir: PathBuf,
    pub default_document_dir: PathBuf,
}

impl AppPaths {
    pub fn discover() -> Self {
        let base = BaseDirs::new();
        let user = UserDirs::new();

        let data_dir = base
            .as_ref()
            .map(|b| b.data_local_dir().join("catchyall"))
            .unwrap_or_else(|| PathBuf::from("/tmp/catchyall-data"));

        let default_partials_dir = data_dir.join("partials");
        let db_path = data_dir.join("state.db");

        let uid = unsafe { libc::geteuid() };
        let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(format!("/run/user/{uid}")));
        let socket_path = runtime_dir.join("catchyall.sock");

        let default_download_dir = user
            .as_ref()
            .and_then(|u| u.download_dir().map(PathBuf::from))
            .or_else(|| base.as_ref().map(|b| b.home_dir().join("Downloads")))
            .unwrap_or_else(|| PathBuf::from("/tmp"));

        let default_video_dir = user
            .as_ref()
            .and_then(|u| u.video_dir().map(PathBuf::from))
            .unwrap_or_else(|| default_download_dir.join("Video"));

        let default_audio_dir = user
            .as_ref()
            .and_then(|u| u.audio_dir().map(PathBuf::from))
            .unwrap_or_else(|| default_download_dir.join("Music"));

        let default_document_dir = user
            .as_ref()
            .and_then(|u| u.document_dir().map(PathBuf::from))
            .unwrap_or_else(|| default_download_dir.join("Documents"));

        Self {
            data_dir,
            default_partials_dir,
            db_path,
            socket_path,
            default_download_dir,
            default_video_dir,
            default_audio_dir,
            default_document_dir,
        }
    }

    pub fn default_categories(&self) -> Vec<CategoryRule> {
        vec![
            CategoryRule {
                name: "Video".into(),
                extensions: vec!["mp4", "mkv", "webm", "avi", "mov", "flv", "wmv"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                dest_dir: None,
            },
            CategoryRule {
                name: "Audio".into(),
                extensions: vec!["mp3", "flac", "opus", "m4a", "ogg", "wav", "aac"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                dest_dir: None,
            },
            CategoryRule {
                name: "ISO".into(),
                extensions: vec!["iso", "img"].into_iter().map(String::from).collect(),
                dest_dir: None,
            },
            CategoryRule {
                name: "Archives".into(),
                extensions: vec!["zip", "tar", "gz", "tgz", "xz", "zst", "bz2", "7z", "rar"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                dest_dir: None,
            },
            CategoryRule {
                name: "Documents".into(),
                extensions: vec!["pdf", "doc", "docx", "xls", "xlsx", "epub", "odt"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                dest_dir: None,
            },
        ]
    }

    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.data_dir)?;
        let _ = std::fs::set_permissions(&self.data_dir, std::fs::Permissions::from_mode(0o700));
        std::fs::create_dir_all(&self.default_partials_dir)?;
        Ok(())
    }
}

/// Lex specialis destination routing: if a specific folder is configured for the file's
/// category/type, it wins; otherwise falls back to the generic Catch-All folder.
pub fn suggest_dest_dir(
    filename: &str,
    is_media: bool,
    media_mode: Option<MediaMode>,
    settings: &Settings,
) -> PathBuf {
    if media_mode == Some(MediaMode::Gallery) {
        return settings
            .categories
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case("Images"))
            .and_then(|c| c.dest_dir.clone())
            .filter(|p| !p.as_os_str().is_empty())
            .or_else(|| Some(directories::UserDirs::new()?.picture_dir()?.to_path_buf()))
            .unwrap_or_else(|| settings.default_download_dir.clone());
    }
    if is_media {
        let target_cat = match media_mode {
            Some(MediaMode::AudioOnly) => "Audio",
            _ => "Video",
        };
        if let Some(dir) = settings
            .categories
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(target_cat))
            .and_then(|c| c.dest_dir.as_ref())
            .filter(|p| !p.as_os_str().is_empty())
        {
            return dir.clone();
        }
    }

    if let Some(ext) = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
    {
        for rule in &settings.categories {
            if rule.extensions.iter().any(|e| e.eq_ignore_ascii_case(&ext))
                && let Some(dir) = rule.dest_dir.as_ref().filter(|p| !p.as_os_str().is_empty())
            {
                return dir.clone();
            }
        }
    }

    settings.default_download_dir.clone()
}

/// Returns available free bytes on the filesystem containing `path` (via `statvfs`).
pub fn free_space_bytes(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    // Walk up until an existing directory is found
    let mut probe = path;
    while !probe.exists() {
        probe = probe.parent()?;
    }

    let c_path = CString::new(probe.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc == 0 {
        Some((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
    } else {
        None
    }
}
