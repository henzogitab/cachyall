//! Confines yt-dlp, ffmpeg and whatever they start: they only see the system programs and the
//! folder they work in, not the user's files. Uses Landlock and seccomp, built into the kernel, so
//! there is nothing to install.
use anyhow::{Result, bail};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use tokio::process::Command;

// From linux/landlock.h
const FS_EXECUTE: u64 = 1 << 0;
const FS_WRITE_FILE: u64 = 1 << 1;
const FS_READ_FILE: u64 = 1 << 2;
const FS_READ_DIR: u64 = 1 << 3;
const FS_REFER: u64 = 1 << 13;
const FS_TRUNCATE: u64 = 1 << 14;
const FS_IOCTL_DEV: u64 = 1 << 15;
const SCOPE_ABSTRACT_UNIX_SOCKET: u64 = 1 << 0;
const SCOPE_SIGNAL: u64 = 1 << 1;

const READ: u64 = FS_EXECUTE | FS_READ_FILE | FS_READ_DIR;
/// Rights that make sense for something that is not a directory.
const FILE_RIGHTS: u64 = FS_EXECUTE | FS_WRITE_FILE | FS_READ_FILE | FS_TRUNCATE | FS_IOCTL_DEV;

#[repr(C)]
struct RulesetAttr {
    handled_access_fs: u64,
    handled_access_net: u64,
    scoped: u64,
}

#[repr(C, packed)]
struct PathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

/// Version of Landlock offered by the kernel, 0 if missing.
fn landlock_abi() -> i64 {
    // SAFETY: with this flag (1 = version) the kernel reads no memory.
    unsafe { libc::syscall(libc::SYS_landlock_create_ruleset, 0usize, 0usize, 1u32) }.max(0)
}

/// Every access that the kernel is able to restrict.
fn all_rights(abi: i64) -> u64 {
    let mut rights = (1u64 << 13) - 1;
    if abi >= 2 {
        rights |= FS_REFER;
    }
    if abi >= 3 {
        rights |= FS_TRUNCATE;
    }
    if abi >= 5 {
        rights |= FS_IOCTL_DEV;
    }
    rights
}

pub fn is_available() -> bool {
    landlock_abi() > 0
}

struct Ruleset {
    fd: OwnedFd,
    rights: u64,
}

impl Ruleset {
    fn new(abi: i64) -> Result<Self> {
        let rights = all_rights(abi);
        let attr = RulesetAttr {
            handled_access_fs: rights,
            handled_access_net: 0,
            scoped: if abi >= 6 {
                SCOPE_ABSTRACT_UNIX_SOCKET | SCOPE_SIGNAL
            } else {
                0
            },
        };
        // Older kernels only know the beginning of the structure
        let size = match abi {
            ..4 => 8usize,
            4..6 => 16,
            _ => 24,
        };
        // SAFETY: `attr` is valid for `size` bytes and outlives the call.
        let fd = unsafe { libc::syscall(libc::SYS_landlock_create_ruleset, &attr, size, 0u32) };
        if fd < 0 {
            bail!("landlock: {}", io::Error::last_os_error());
        }
        // SAFETY: a new descriptor that nobody else owns.
        let fd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
        Ok(Self { fd, rights })
    }

    /// Paths that do not exist are ignored: there is nothing to reach.
    fn allow(&self, path: &Path, access: u64) -> Result<()> {
        let Ok(target) = File::options()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_CLOEXEC)
            .open(path)
        else {
            return Ok(());
        };
        let mut allowed_access = access & self.rights;
        if !target.metadata()?.is_dir() {
            allowed_access &= FILE_RIGHTS;
        }
        let attr = PathBeneathAttr {
            allowed_access,
            parent_fd: target.as_raw_fd(),
        };
        // SAFETY: both descriptors are open and `attr` outlives the call (1 = path rule).
        let ok = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                self.fd.as_raw_fd(),
                1u32,
                &attr,
                0u32,
            )
        };
        if ok != 0 {
            bail!(
                "landlock: {}: {}",
                path.display(),
                io::Error::last_os_error()
            );
        }
        Ok(())
    }
}

#[cfg(target_arch = "x86_64")]
const AUDIT_ARCH: u32 = 0xC000_003E;
#[cfg(target_arch = "aarch64")]
const AUDIT_ARCH: u32 = 0xC000_00B7;

/// Denies local sockets: through the session bus a program could ask others to act outside the
/// sandbox. Network sockets and pipes keep working.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
fn socket_filter() -> Vec<libc::sock_filter> {
    let stmt = |code: u32, k: u32| libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf: 0,
        k,
    };
    let jump = |code: u32, k: u32, jt: u8, jf: u8| libc::sock_filter {
        code: (libc::BPF_JMP | code | libc::BPF_K) as u16,
        jt,
        jf,
        k,
    };
    let load = libc::BPF_LD | libc::BPF_W | libc::BPF_ABS;
    let ret = libc::BPF_RET | libc::BPF_K;
    let deny = libc::SECCOMP_RET_ERRNO | libc::EACCES as u32;
    vec![
        stmt(load, 4), // seccomp_data.arch
        jump(libc::BPF_JEQ, AUDIT_ARCH, 0, 7),
        stmt(load, 0),                          // seccomp_data.nr
        jump(libc::BPF_JGE, 0x4000_0000, 5, 0), // x32 calls
        jump(libc::BPF_JEQ, libc::SYS_io_uring_setup as u32, 4, 0),
        jump(libc::BPF_JEQ, libc::SYS_socket as u32, 0, 2),
        stmt(load, 16), // First argument
        jump(libc::BPF_JEQ, libc::AF_UNIX as u32, 1, 0),
        stmt(ret, libc::SECCOMP_RET_ALLOW),
        stmt(ret, deny),
    ]
}

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
fn socket_filter() -> Vec<libc::sock_filter> {
    Vec::new()
}

/// Folder and variables of the program, beyond what every program needs.
pub struct Sandbox<'a> {
    /// Private folder for caches and temporary files.
    pub cache_dir: &'a Path,
    /// Where the program works, if it writes anything.
    pub work_dir: Option<&'a Path>,
    /// A single file it has to read and update.
    pub file: Option<&'a Path>,
    /// Other files and folders of the program.
    pub readable: &'a [PathBuf],
    pub writable: &'a [PathBuf],
    /// Browser whose cookies are used, as written for yt-dlp.
    pub cookies_browser: Option<&'a str>,
}

/// Variables passed on: the others may hold passwords and keys of other programs.
const ENV: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "LANGUAGE",
    "TZ",
    "TERM",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "XDG_CONFIG_HOME",
];
/// Needed to ask the password manager for the key of the cookies.
const ENV_KEYRING: &[&str] = &[
    "DBUS_SESSION_BUS_ADDRESS",
    "XDG_RUNTIME_DIR",
    "XDG_CURRENT_DESKTOP",
    "XDG_SESSION_DESKTOP",
    "DESKTOP_SESSION",
    "KDE_FULL_SESSION",
    "KDE_SESSION_VERSION",
    "GNOME_DESKTOP_SESSION_ID",
    "DISPLAY",
    "WAYLAND_DISPLAY",
    "XAUTHORITY",
];

/// Folders holding the profiles of a browser.
fn browser_dirs(spec: &str, home: &Path) -> Vec<PathBuf> {
    let name = spec
        .split(['+', ':'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let mut dirs: Vec<PathBuf> = match name.as_str() {
        "brave" => &[".config/BraveSoftware"][..],
        "chrome" => &[".config/google-chrome"],
        "chromium" => &[".config/chromium"],
        "edge" => &[".config/microsoft-edge"],
        "opera" => &[".config/opera"],
        "vivaldi" => &[".config/vivaldi"],
        "firefox" => &[
            ".mozilla/firefox",
            ".config/mozilla/firefox",
            ".var/app/org.mozilla.firefox",
            "snap/firefox/common/.mozilla/firefox",
        ],
        _ => &[],
    }
    .iter()
    .map(|d| home.join(d))
    .collect();
    // A profile given with its path: `firefox:~/.zen/profile::container`
    if let Some(profile) = spec.split("::").next().and_then(|s| s.split_once(':')) {
        match profile.1.strip_prefix("~/") {
            Some(rest) => dirs.push(home.join(rest)),
            None if profile.1.starts_with('/') => dirs.push(profile.1.into()),
            None => {}
        }
    }
    // Never open everything by mistake
    dirs.retain(|d| !home.starts_with(d));
    dirs
}

/// Where a program installed outside the system folders keeps its files.
fn program_dirs(program: &str, home: &Path) -> Vec<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let mut dirs = Vec::new();
    for dir in std::env::split_paths(&path).filter(|d| d.is_absolute()) {
        let link = dir.join(program);
        let Ok(real) = link.canonicalize() else {
            continue;
        };
        if real.starts_with("/usr") {
            return dirs;
        }
        dirs.push(link);
        dirs.push(real.clone());
        if let Some(folder) = real.parent() {
            if let Some(venv) = folder
                .parent()
                .filter(|d| d.join("pyvenv.cfg").is_file() && !home.starts_with(d))
            {
                dirs.push(venv.to_path_buf());
            }
            if folder == home.join(".local/bin") {
                dirs.push(home.join(".local/lib"));
            }
        }
        return dirs;
    }
    dirs
}

impl Sandbox<'_> {
    /// Prepares `cmd` to start confined. Without support in the kernel it starts as before.
    pub fn apply(&self, cmd: &mut Command) -> Result<()> {
        let home = directories::BaseDirs::new()
            .map(|d| d.home_dir().to_path_buf())
            .unwrap_or_else(|| "/nonexistent".into());
        let tmp = self.cache_dir.join("tmp");
        std::fs::create_dir_all(&tmp)?;

        // Only Chromium-based browsers encrypt cookies with a key kept by the password manager
        let needs_keyring = self
            .cookies_browser
            .is_some_and(|b| !b.to_ascii_lowercase().starts_with("firefox"));
        cmd.env_clear();
        for (name, value) in std::env::vars_os() {
            let known = |list: &[&str]| list.iter().any(|n| name == *n);
            if known(ENV)
                || name.as_bytes().starts_with(b"LC_")
                || needs_keyring && known(ENV_KEYRING)
            {
                cmd.env(name, value);
            }
        }
        cmd.env("XDG_CACHE_HOME", self.cache_dir)
            .env("TMPDIR", &tmp);

        let abi = landlock_abi();
        if abi == 0 {
            tracing::warn!("Landlock is not available: yt-dlp and ffmpeg run without a sandbox");
            return Ok(());
        }
        let rules = Ruleset::new(abi)?;
        for dir in [
            "/usr",
            "/bin",
            "/sbin",
            "/lib",
            "/lib32",
            "/lib64",
            "/etc",
            "/opt",
            "/nix",
            "/gnu",
            // Not the whole /proc: it shows the variables and files of the other programs
            "/proc/cpuinfo",
            "/proc/meminfo",
            "/proc/stat",
            "/proc/version",
            "/proc/filesystems",
            "/proc/sys/kernel",
            "/proc/sys/vm",
            "/sys/devices/system/cpu",
            "/sys/fs/cgroup",
            "/var/cache/fontconfig",
            "/run/current-system",
        ] {
            rules.allow(Path::new(dir), READ)?;
        }
        // Often a link to a file elsewhere
        for file in ["/etc/resolv.conf", "/etc/localtime"] {
            if let Ok(real) = Path::new(file).canonicalize() {
                rules.allow(&real, READ)?;
            }
        }
        for dev in [
            "/dev/null",
            "/dev/zero",
            "/dev/full",
            "/dev/random",
            "/dev/urandom",
        ] {
            rules.allow(Path::new(dev), READ | FS_WRITE_FILE | FS_TRUNCATE)?;
        }
        for program in [
            "yt-dlp",
            "gallery-dl",
            "ffmpeg",
            "ffprobe",
            "deno",
            "node",
            "bun",
            "qjs",
        ] {
            for dir in program_dirs(program, &home) {
                rules.allow(&dir, READ)?;
            }
        }
        for config in [".config/yt-dlp", ".config/yt-dlp.conf"] {
            rules.allow(&home.join(config), READ)?;
        }
        if let Some(browser) = self.cookies_browser {
            for dir in browser_dirs(browser, &home) {
                rules.allow(&dir, READ)?;
            }
        }
        for path in self.readable {
            rules.allow(path, READ)?;
        }
        for path in self.writable {
            rules.allow(path, u64::MAX)?;
        }
        rules.allow(self.cache_dir, u64::MAX)?;
        for path in self.work_dir.into_iter().chain(self.file) {
            rules.allow(path, u64::MAX)?;
        }

        let filter = if needs_keyring {
            Vec::new()
        } else {
            socket_filter()
        };
        // SAFETY: only direct system calls, on memory allocated before the fork.
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                    || libc::syscall(libc::SYS_landlock_restrict_self, rules.fd.as_raw_fd(), 0u32)
                        != 0
                {
                    return Err(io::Error::last_os_error());
                }
                if !filter.is_empty() {
                    let program = libc::sock_fprog {
                        len: filter.len() as u16,
                        filter: filter.as_ptr().cast_mut(),
                    };
                    if libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        Ok(())
    }
}
