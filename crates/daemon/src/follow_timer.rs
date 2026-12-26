//! systemd user timer that wakes the daemon to check the followed links when the app is closed.
//! The unit exits as soon as it is done, so nothing stays in memory in between.
use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const SERVICE: &str = "catchyall-follow.service";
const TIMER: &str = "catchyall-follow.timer";

/// Removes the timer of CachyAll, the old name of the app: `sync` makes a new one if needed.
pub fn remove_old() {
    const OLD_SERVICE: &str = "cachyall-follow.service";
    const OLD_TIMER: &str = "cachyall-follow.timer";
    let Some(dir) = unit_dir().filter(|d| d.join(OLD_TIMER).exists()) else {
        return;
    };
    let _ = systemctl(&["disable", "--now", OLD_TIMER]);
    let _ = std::fs::remove_file(dir.join(OLD_TIMER));
    let _ = std::fs::remove_file(dir.join(OLD_SERVICE));
    let _ = systemctl(&["daemon-reload"]);
}

/// Quotes a value for a unit file.
fn quote(value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%");
    format!("\"{escaped}\"")
}

fn units(exe: &Path, path_env: &str, minutes: u32) -> (String, String) {
    let service = format!(
        "[Unit]\n\
         Description=CatchyAll: check the followed links\n\n\
         [Service]\n\
         Type=exec\n\
         ExecStart={} --once\n\
         Environment={}\n\
         Nice=10\n\
         IOSchedulingClass=idle\n",
        quote(&exe.to_string_lossy()).replace('$', "$$"),
        quote(&format!("PATH={path_env}")),
    );
    let timer = format!(
        "[Unit]\n\
         Description=CatchyAll: check the followed links\n\n\
         [Timer]\n\
         OnStartupSec=3min\n\
         OnUnitActiveSec={minutes}min\n\
         RandomizedDelaySec=1min\n\n\
         [Install]\n\
         WantedBy=timers.target\n"
    );
    (service, timer)
}

fn unit_dir() -> Option<PathBuf> {
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".config")))?;
    Some(config.join("systemd/user"))
}

fn systemctl(args: &[&str]) -> Result<()> {
    let out = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .context("systemctl")?;
    if !out.status.success() {
        bail!("{}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(())
}

/// Makes the timer match the shortest interval in use, or removes it if nothing is followed.
/// Does nothing if it is already right.
pub fn sync(minutes: Option<u32>) -> Result<()> {
    let dir = unit_dir().context("no configuration folder")?;
    let (service_path, timer_path) = (dir.join(SERVICE), dir.join(TIMER));
    let Some(minutes) = minutes else {
        if timer_path.exists() {
            let _ = systemctl(&["disable", "--now", TIMER]);
            let _ = std::fs::remove_file(&timer_path);
            let _ = std::fs::remove_file(&service_path);
            systemctl(&["daemon-reload"])?;
        }
        return Ok(());
    };
    let exe = std::env::current_exe()?;
    // After an update the running program is reported as deleted: the new one has the same path
    let exe = PathBuf::from(exe.to_string_lossy().trim_end_matches(" (deleted)"));
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin".into());
    let (service, timer) = units(&exe, &path_env, minutes);
    let current = |p: &Path| std::fs::read_to_string(p).unwrap_or_default();
    // PATH depends on how the daemon was started: alone it is not worth a rewrite
    let same_service = current(&service_path)
        .lines()
        .filter(|l| !l.starts_with("Environment="))
        .eq(service.lines().filter(|l| !l.starts_with("Environment=")));
    if same_service && current(&timer_path) == timer {
        return Ok(());
    }
    std::fs::create_dir_all(&dir)?;
    std::fs::write(&service_path, service)?;
    std::fs::write(&timer_path, timer)?;
    systemctl(&["daemon-reload"])?;
    systemctl(&["enable", TIMER])?;
    systemctl(&["restart", TIMER])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unit_files_are_escaped() {
        let (service, timer) = units(Path::new("/home/a b/100%/catchyalld"), "/usr/bin", 30);
        assert!(service.contains("ExecStart=\"/home/a b/100%%/catchyalld\" --once\n"));
        assert!(service.contains("Environment=\"PATH=/usr/bin\"\n"));
        assert!(timer.contains("OnUnitActiveSec=30min\n"));
    }
}
