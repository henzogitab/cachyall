//! Vaults declared by Cryptomator and Plasma Vault, recognized even if CatchyAll never saw them open.
use crate::mounts;
use std::path::{Path, PathBuf};

/// The mount point of the declared vault that `path` (already resolved) belongs to.
pub fn declared_vault(path: &Path) -> Option<PathBuf> {
    find(directories::BaseDirs::new()?.home_dir(), path)
}

fn find(home: &Path, path: &Path) -> Option<PathBuf> {
    let read = |file: &str| std::fs::read_to_string(home.join(file)).unwrap_or_default();
    // Where Cryptomator opens the vaults without a folder of their own
    let default_dir = mounts::resolve(&home.join(".local/share/Cryptomator/mnt"));
    if let Ok(rest) = path.strip_prefix(&default_dir)
        && let Some(name) = rest.components().next()
    {
        return Some(default_dir.join(name));
    }
    cryptomator_mounts(&read(".config/Cryptomator/settings.json"))
        .into_iter()
        .chain(plasma_mounts(&read(".config/plasmavaultrc"), home))
        .filter(|mount| mount.is_absolute() && mount.parent().is_some())
        .map(|mount| mounts::resolve(&mount))
        .find(|mount| path.starts_with(mount))
}

fn cryptomator_mounts(json: &str) -> Vec<PathBuf> {
    let settings: serde_json::Value = serde_json::from_str(json).unwrap_or_default();
    settings["directories"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|vault| {
            // The second name is the one of the versions before 1.7
            let old = || {
                vault["useCustomMountPath"]
                    .as_bool()
                    .filter(|used| *used)
                    .and_then(|_| vault["customMountPath"].as_str())
            };
            vault["mountPoint"].as_str().or_else(old)
        })
        .map(PathBuf::from)
        .collect()
}

fn plasma_mounts(rc: &str, home: &Path) -> Vec<PathBuf> {
    rc.lines()
        .filter_map(|line| line.split_once('='))
        // `mountPoint[$e]` if the value has variables
        .filter(|(key, _)| key.split('[').next() == Some("mountPoint"))
        .map(|(_, value)| match value.trim().strip_prefix("$HOME/") {
            Some(rest) => home.join(rest),
            None => PathBuf::from(value.trim()),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_vaults() {
        let home = std::env::temp_dir().join(format!("catchyall-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(home.join(".config/Cryptomator")).unwrap();
        let home = home.canonicalize().unwrap();
        let at = |path: &str| find(&home, &home.join(path));
        assert_eq!(at("Docs/x"), None);
        std::fs::write(
            home.join(".config/Cryptomator/settings.json"),
            format!(
                r#"{{"directories":[{{"mountPoint":null}},{{"mountPoint":"{0}/Docs"}},
                {{"useCustomMountPath":false,"customMountPath":"{0}/Unused"}}]}}"#,
                home.display()
            ),
        )
        .unwrap();
        std::fs::write(
            home.join(".config/plasmavaultrc"),
            "[EncryptedDevices]\n/x/a.enc=true\n\n[/x/a.enc]\nmountPoint[$e]=$HOME/Vaults/A\n",
        )
        .unwrap();
        assert_eq!(at("Docs/x"), Some(home.join("Docs")));
        assert_eq!(at("Documents"), None);
        assert_eq!(at("Unused/x"), None);
        assert_eq!(at("Vaults/A"), Some(home.join("Vaults/A")));
        assert_eq!(at("Vaults/B"), None);
        let mnt = ".local/share/Cryptomator/mnt";
        assert_eq!(at(mnt), None);
        assert_eq!(
            at(&format!("{mnt}/Work/Film/New")),
            Some(home.join(mnt).join("Work"))
        );
        std::fs::remove_dir_all(&home).unwrap();
    }
}
