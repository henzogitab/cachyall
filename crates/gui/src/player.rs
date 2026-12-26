//! Opens a video player on an address served by the daemon.
use catchyall_core::i18n::t;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// Players able to read from an address, by command or Flatpak identifier.
const PLAYERS: &[&str] = &[
    "mpv",
    "haruna",
    "vlc",
    "celluloid",
    "smplayer",
    "clapper",
    "io.mpv.Mpv",
    "org.kde.haruna",
    "org.videolan.VLC",
    "io.github.celluloid_player.Celluloid",
    "info.smplayer.SMPlayer",
    "com.github.rafostar.Clapper",
];

fn folders() -> Vec<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let mut dirs: Vec<PathBuf> = std::env::split_paths(&path).collect();
    dirs.push("/var/lib/flatpak/exports/bin".into());
    if let Some(home) = std::env::var_os("HOME") {
        dirs.push(Path::new(&home).join(".local/share/flatpak/exports/bin"));
    }
    dirs
}

/// The player that opens videos by default (`org.kde.haruna.desktop`), if it is a known one.
fn default_player() -> Option<&'static str> {
    let out = Command::new("xdg-mime")
        .args(["query", "default", "video/x-matroska"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let id = String::from_utf8(out.stdout).ok()?.to_ascii_lowercase();
    let id = id.trim().trim_end_matches(".desktop");
    PLAYERS
        .iter()
        .find(|p| p.to_ascii_lowercase() == id)
        .or_else(|| PLAYERS.iter().find(|p| id.rsplit('.').next() == Some(p)))
        .copied()
}

/// Blocks for as long as it takes to find the player, not for the whole playback.
pub fn open(url: &str) -> Result<(), String> {
    let dirs = folders();
    let program = default_player()
        .into_iter()
        .chain(PLAYERS.iter().copied())
        .find_map(|name| dirs.iter().map(|d| d.join(name)).find(|p| p.is_file()))
        .ok_or(t(
            "No video player found: install mpv, Haruna or VLC",
            "Nessun lettore video trovato: installa mpv, Haruna o VLC",
        ))?;
    let mut child = Command::new(program)
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;
    std::thread::spawn(move || child.wait());
    Ok(())
}
