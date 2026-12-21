use crate::models::{CategoryRule, MediaMode, Settings};
use directories::{BaseDirs, UserDirs};
use std::path::{Path, PathBuf};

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
            .map(|b| b.data_local_dir().join("cachyall"))
            .unwrap_or_else(|| PathBuf::from("/tmp/cachyall-data"));

        let default_partials_dir = data_dir.join("partials");
        let db_path = data_dir.join("state.db");

        let socket_path = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp"))
            .join("cachyall.sock");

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
            .unwrap_or_else(|| default_download_dir.join("Musica"));

        let default_document_dir = user
            .as_ref()
            .and_then(|u| u.document_dir().map(PathBuf::from))
            .unwrap_or_else(|| default_download_dir.join("Documenti"));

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
                extensions: vec!["iso", "img"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                dest_dir: None,
            },
            CategoryRule {
                name: "Archivi".into(),
                extensions: vec!["zip", "tar", "gz", "tgz", "xz", "zst", "bz2", "7z", "rar"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                dest_dir: None,
            },
            CategoryRule {
                name: "Documenti".into(),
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
            if rule
                .extensions
                .iter()
                .any(|e| e.eq_ignore_ascii_case(&ext))
            {
                if let Some(dir) = rule
                    .dest_dir
                    .as_ref()
                    .filter(|p| !p.as_os_str().is_empty())
                {
                    return dir.clone();
                }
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
