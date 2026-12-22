//! Encrypted folders mounted through FUSE (Cryptomator, gocryptfs, CryFS, Plasma Vaults...).
//!
//! When such a folder is locked, its mount point becomes a plain directory of the unencrypted disk.
//! Everything written for it must therefore go through a [`MountRoot`]: a handle on the mounted
//! root that never resolves to the directory below. While it is held, a normal unmount is refused.
use anyhow::{Result, anyhow, bail};
use std::ffi::OsString;
use std::fs::File;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

/// Folder holding unfinished downloads inside an encrypted mount.
pub const PARTIALS_DIR_NAME: &str = ".cachyall-partials";

const MOUNTINFO: &str = "/proc/self/mountinfo";

/// FUSE filesystems that are not encrypted folders.
const NOT_VAULTS: &[&str] = &[
    "sshfs",
    "rclone",
    "portal",
    "gvfsd-fuse",
    "s3fs",
    "ntfs-3g",
    "mergerfs",
    "bindfs",
    "lxcfs",
    "jmtpfs",
    "simple-mtpfs",
    "squashfuse",
    "snapfuse",
    "curlftpfs",
    "google-drive-ocamlfuse",
    "onedriver",
    "kio-fuse",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountInfo {
    pub mount_point: PathBuf,
    pub fs_type: String,
    dev: (u32, u32),
}

impl MountInfo {
    pub fn is_vault(&self) -> bool {
        self.fs_type == "fuse"
            || self
                .fs_type
                .strip_prefix("fuse.")
                .is_some_and(|kind| !NOT_VAULTS.contains(&kind) && !kind.ends_with(".AppImage"))
    }
}

/// Decodes the octal escapes (`\040` for a space) used in `/proc/self/mountinfo`.
fn unescape(field: &str) -> PathBuf {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && let Some(code) = field.get(i + 1..i + 4)
            && let Ok(byte) = u8::from_str_radix(code, 8)
        {
            out.push(byte);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    PathBuf::from(OsString::from_vec(out))
}

fn parse_mountinfo(raw: &str) -> Vec<MountInfo> {
    raw.lines()
        .filter_map(|line| {
            let (left, right) = line.split_once(" - ")?;
            let mut left = left.split(' ').skip(2);
            let (major, minor) = left.next()?.split_once(':')?;
            Some(MountInfo {
                mount_point: unescape(left.nth(1)?),
                fs_type: right.split(' ').next()?.to_string(),
                dev: (major.parse().ok()?, minor.parse().ok()?),
            })
        })
        .collect()
}

/// Mounts in mount order: with stacked mounts the last one on a path is the visible one.
pub fn list_mounts() -> Vec<MountInfo> {
    std::fs::read_to_string(MOUNTINFO)
        .map(|raw| parse_mountinfo(&raw))
        .unwrap_or_default()
}

/// The mount that contains `path` (already resolved).
pub fn mount_containing(path: &Path) -> Option<MountInfo> {
    list_mounts()
        .into_iter()
        .filter(|m| path.starts_with(&m.mount_point))
        .max_by_key(|m| m.mount_point.components().count())
}

/// Resolves symlinks and `..` like `canonicalize`, but also for paths that do not exist (yet), such
/// as a link into a locked vault.
pub fn resolve(path: &Path) -> PathBuf {
    fn walk(path: &Path, base: &mut PathBuf, depth: u32) {
        for comp in path.components() {
            match comp {
                Component::RootDir | Component::Prefix(_) => *base = PathBuf::from("/"),
                Component::CurDir => {}
                Component::ParentDir => {
                    base.pop();
                }
                Component::Normal(name) => {
                    let next = base.join(name);
                    match std::fs::read_link(&next) {
                        Ok(target) if depth < 40 => walk(&target, base, depth + 1),
                        _ => *base = next,
                    }
                }
            }
        }
    }
    let mut out = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    walk(path, &mut out, 0);
    out
}

/// Handle on the root of a mounted filesystem.
#[derive(Debug)]
pub struct MountRoot {
    mount_point: PathBuf,
    dir: OwnedFd,
}

impl MountRoot {
    /// Fails if nothing is mounted on `mount_point` or if the filesystem no longer answers.
    pub fn open(mount_point: &Path) -> Result<Self> {
        let info = list_mounts()
            .into_iter()
            .rfind(|m| m.mount_point == mount_point)
            .ok_or_else(|| anyhow!("{} non è montato", mount_point.display()))?;
        let dir: File = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY)
            .open(mount_point)?;
        // It may have been unmounted right before the open: make sure this is not the bare folder.
        let dev = dir.metadata()?.dev();
        if (libc::major(dev), libc::minor(dev)) != info.dev {
            bail!("{} non è montato", mount_point.display());
        }
        Ok(Self {
            mount_point: mount_point.to_path_buf(),
            dir: dir.into(),
        })
    }

    fn fd_path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.dir.as_raw_fd()))
    }

    /// Rewrites a path inside the mount so that it is reached through this handle.
    pub fn map(&self, path: &Path) -> PathBuf {
        match path.strip_prefix(&self.mount_point) {
            Ok(rel) => self.fd_path().join(rel),
            Err(_) => path.to_path_buf(),
        }
    }

    /// Inverse of [`Self::map`].
    pub fn unmap(&self, path: &Path) -> PathBuf {
        match path.strip_prefix(self.fd_path()) {
            Ok(rel) => self.mount_point.join(rel),
            Err(_) => path.to_path_buf(),
        }
    }
}

pub fn is_open(mount_point: &Path) -> bool {
    MountRoot::open(mount_point).is_ok()
}

/// Tells whether the mount table changed, with one non-blocking `poll` per call.
pub struct MountWatcher {
    file: Option<File>,
}

impl MountWatcher {
    pub fn new() -> Self {
        Self {
            file: File::open(MOUNTINFO).ok(),
        }
    }

    pub fn changed(&mut self) -> bool {
        let Some(file) = &self.file else {
            return false;
        };
        let mut fd = libc::pollfd {
            fd: file.as_raw_fd(),
            events: libc::POLLPRI,
            revents: 0,
        };
        // SAFETY: one valid pollfd, zero timeout.
        let ready = unsafe { libc::poll(&mut fd, 1, 0) };
        ready > 0 && fd.revents & (libc::POLLPRI | libc::POLLERR) != 0
    }
}

impl Default for MountWatcher {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mountinfo() {
        let raw = "\
22 1 0:20 / / rw,relatime shared:1 - btrfs /dev/nvme0n1p2 rw
90 22 0:51 / /home/e/My\\040Vault rw,nosuid,nodev - fuse.gocryptfs /home/e/c rw
91 22 0:52 / /home/e/.local/share/Cryptomator/mnt/A rw - fuse.fusefs1445802527 fusefs rw
92 22 0:53 / /mnt/server rw - fuse.sshfs host:/ rw
93 22 8:1 / /mnt/win rw - fuseblk /dev/sda1 rw";
        let m = parse_mountinfo(raw);
        assert_eq!(m.len(), 5);
        assert_eq!(m[1].mount_point, Path::new("/home/e/My Vault"));
        assert_eq!(m[1].dev, (0, 51));
        let vaults: Vec<bool> = m.iter().map(MountInfo::is_vault).collect();
        assert_eq!(vaults, [false, true, true, false, false]);
    }

    #[test]
    fn resolves_dangling_links_and_parents() {
        let base = std::env::temp_dir().join(format!("cachyall-res-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let base = base.canonicalize().unwrap();
        std::os::unix::fs::symlink(base.join("mnt/V"), base.join("link")).unwrap();
        assert_eq!(resolve(&base.join("link/film")), base.join("mnt/V/film"));
        assert_eq!(resolve(&base.join("a/../b")), base.join("b"));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn a_plain_folder_is_not_a_mount() {
        assert!(MountRoot::open(&std::env::temp_dir().join("nope")).is_err());
        assert!(!is_open(Path::new("/proc/self")));
    }
}
