//! Can a download be saved in a folder? Asked before downloading, not at the end.
use crate::i18n::t;
use crate::{mounts, tr};
use serde::{Deserialize, Serialize};
use std::ffi::CString;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FolderState {
    Ready,
    /// It does not exist, but it can be created.
    ToCreate,
    /// In an encrypted folder that is closed: downloads wait for it.
    VaultClosed,
    NotWritable,
    /// The path does not start with `/`.
    NotAbsolute,
    /// It is on a disk that is not mounted here.
    DiskMissing(PathBuf),
}

impl FolderState {
    /// Why nothing can be saved in `dir`.
    pub fn problem(&self, dir: &Path) -> Option<String> {
        match self {
            Self::Ready | Self::ToCreate | Self::VaultClosed => None,
            Self::NotWritable => Some(tr!(
                "CatchyAll cannot write in {}",
                "CatchyAll non può scrivere in {}",
                dir.display()
            )),
            Self::NotAbsolute => Some(
                t(
                    "The folder must be a full path, starting with /",
                    "La cartella va scritta per intero, a partire da /",
                )
                .into(),
            ),
            Self::DiskMissing(mount) => Some(tr!(
                "The disk or network folder {} is not connected",
                "Il disco o la cartella di rete {} non è collegato",
                mount.display()
            )),
        }
    }
}

pub fn check(dir: &Path) -> FolderState {
    if !dir.is_absolute() {
        return FolderState::NotAbsolute;
    }
    let dir = mounts::resolve(dir);
    if let Some(mount) = missing_disk(&dir) {
        return FolderState::DiskMissing(mount);
    }
    let Some(existing) = dir.ancestors().find(|p| p.symlink_metadata().is_ok()) else {
        return FolderState::NotWritable;
    };
    if !existing.is_dir() || !can_write(existing) {
        FolderState::NotWritable
    } else if existing == dir {
        FolderState::Ready
    } else {
        FolderState::ToCreate
    }
}

fn can_write(dir: &Path) -> bool {
    let Ok(path) = CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `path` is a valid C string.
    unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

/// The mount point of the disk that `dir` (already resolved) belongs to, if it is not mounted.
/// Without this check the file would end up on the disk below, hidden once the right one is back.
pub fn missing_disk(dir: &Path) -> Option<PathBuf> {
    let fstab = std::fs::read_to_string("/etc/fstab").unwrap_or_default();
    find_missing_disk(dir, &fstab, mounts::is_mounted)
}

fn find_missing_disk(
    dir: &Path,
    fstab: &str,
    is_mounted: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    // Where desktops mount external disks: /run/media/<user>/<disk>
    let external = dir
        .strip_prefix("/run/media")
        .ok()
        .and_then(|rest| {
            let mut parts = rest.components();
            Some(Path::new(parts.next()?.as_os_str()).join(parts.next()?))
        })
        .map(|disk| Path::new("/run/media").join(disk));
    fstab
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_whitespace().nth(1))
        .filter(|field| field.starts_with('/') && *field != "/")
        .map(|field| mounts::resolve(&mounts::unescape(field)))
        .chain(external)
        .filter(|mount| dir.starts_with(mount))
        .max_by_key(|mount| mount.components().count())
        .filter(|mount| !is_mounted(mount))
}

/// Why a finished file could not be saved, in plain words.
pub fn save_error(dir: &Path, err: &anyhow::Error) -> String {
    let reason = err
        .chain()
        .find_map(|e| e.downcast_ref::<std::io::Error>())
        .and_then(|e| match e.kind() {
            ErrorKind::NotFound => Some(t(
                "the folder does not exist and cannot be created",
                "la cartella non esiste e non si può creare",
            )),
            ErrorKind::PermissionDenied => Some(t(
                "you are not allowed to write there",
                "non hai il permesso di scriverci",
            )),
            ErrorKind::ReadOnlyFilesystem => {
                Some(t("the disk is read-only", "il disco è in sola lettura"))
            }
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => {
                Some(t("the disk is full", "il disco è pieno"))
            }
            ErrorKind::NotADirectory | ErrorKind::AlreadyExists => Some(t(
                "there is a file with the name of the folder",
                "esiste già un file con il nome della cartella",
            )),
            _ => None,
        })
        .map_or_else(|| err.to_string(), String::from);
    tr!(
        "Cannot save in {}: {reason}",
        "Impossibile salvare in {}: {reason}",
        dir.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_and_forbidden_folders() {
        let base = std::env::temp_dir().join(format!("catchyall-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let base = base.canonicalize().unwrap();
        assert_eq!(check(&base), FolderState::Ready);
        assert_eq!(check(&base.join("a/b")), FolderState::ToCreate);
        assert!(!base.join("a").exists());
        std::fs::write(base.join("file"), "").unwrap();
        assert_eq!(check(&base.join("file")), FolderState::NotWritable);
        assert_eq!(check(&base.join("file/x")), FolderState::NotWritable);
        assert_eq!(check(Path::new("~/Downloads")), FolderState::NotAbsolute);
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn disconnected_disks() {
        let fstab = "# /dev/x /srv/commented ext4\n\
                     UUID=1 / btrfs defaults 0 0\n\
                     UUID=2 none swap sw 0 0\n\
                     UUID=3 /srv/no\\040disk ext4 nofail 0 2\n\
                     UUID=4 /srv/no\\040disk/inner ext4 nofail 0 2\n";
        let mounted = |m: &Path| m == Path::new("/srv/no disk/inner");
        let find = |dir: &str| find_missing_disk(Path::new(dir), fstab, mounted);
        assert_eq!(find("/srv/no disk/Video"), Some("/srv/no disk".into()));
        assert_eq!(find("/srv/no disk/inner/Video"), None);
        assert_eq!(find("/srv/commented/x"), None);
        assert_eq!(find("/home/u/Downloads"), None);
        assert_eq!(
            find("/run/media/u/USB/Film"),
            Some("/run/media/u/USB".into())
        );
    }
}
