use anyhow::{Context, Result};
use catchyall_core::i18n::t;
use catchyall_core::tr;
use directories::BaseDirs;
use serde_json::json;
use std::path::{Path, PathBuf};

pub const NATIVE_HOST_NAME: &str = "org.catchyall.host";
/// Set by the `key` in browser-ext/manifest.json, whatever folder it is loaded from.
pub const CHROMIUM_EXT_ID: &str = "fekcabliiaehblgpeaniohhglididggo";
pub const FIREFOX_EXT_ID: &str = "catchyall@catchyall.org";

/// Command name and configuration folder.
const CHROMIUM_BROWSERS: &[(&str, &str)] = &[
    ("brave", "BraveSoftware/Brave-Browser"),
    ("chrome", "google-chrome"),
    ("chromium", "chromium"),
    ("vivaldi", "vivaldi"),
];

/// Up to 1.2.0 the app was called CachyAll: browsers connected to it are connected to the new one.
pub fn update_old_browser_links() {
    const OLD_MANIFEST: &str = "org.cachyall.host.json";
    let Some(base) = BaseDirs::new() else { return };
    for (browser, profile) in CHROMIUM_BROWSERS {
        let dir = base.config_dir().join(profile).join("NativeMessagingHosts");
        let old = dir.join(OLD_MANIFEST);
        let Ok(raw) = std::fs::read_to_string(&old) else {
            continue;
        };
        let extra_id = serde_json::from_str::<serde_json::Value>(&raw)
            .ok()
            .and_then(|v| {
                let ids = v["allowed_origins"].as_array()?.iter();
                ids.filter_map(|o| o.as_str()?.strip_prefix("chrome-extension://"))
                    .map(|id| id.trim_end_matches('/').to_string())
                    .find(|id| id != CHROMIUM_EXT_ID)
            });
        let is_new = dir.join(format!("{NATIVE_HOST_NAME}.json")).exists();
        if is_new || setup_chromium_family(browser, extra_id.as_deref()).is_ok() {
            let _ = std::fs::remove_file(&old);
        }
    }
    let old = base
        .home_dir()
        .join(".mozilla/native-messaging-hosts")
        .join(OLD_MANIFEST);
    if old.exists() && setup_firefox().is_ok() {
        let _ = std::fs::remove_file(&old);
    }
}

/// Removes the files installed under the old name. The command stays, and opens the new app.
fn remove_old_install(base: &BaseDirs, local_bin: &Path) {
    let old_command = local_bin.join("cachyall");
    if old_command.symlink_metadata().is_ok_and(|m| m.is_file()) {
        let _ = std::fs::remove_file(&old_command);
        let _ = std::os::unix::fs::symlink("catchyall", &old_command);
    }
    for name in ["cachyalld", "cachyall-host"] {
        let _ = std::fs::remove_file(local_bin.join(name));
    }
    let data = base.data_local_dir();
    let _ = std::fs::remove_file(data.join("applications/org.cachyall.CachyAll.desktop"));
    let _ =
        std::fs::remove_file(data.join("icons/hicolor/scalable/apps/org.cachyall.CachyAll.svg"));
}

/// `extra_id`: a copy of the extension with another identifier.
pub fn setup_chromium_family(browser: &str, extra_id: Option<&str>) -> Result<PathBuf> {
    let base = BaseDirs::new().context(t(
        "Cannot determine home directory",
        "Impossibile trovare la cartella home",
    ))?;
    let Some((_, profile)) = CHROMIUM_BROWSERS.iter().find(|(name, _)| *name == browser) else {
        anyhow::bail!(tr!(
            "Unsupported browser: {browser}",
            "Browser non supportato: {browser}"
        ))
    };
    let host_dir = base.config_dir().join(profile).join("NativeMessagingHosts");
    let allowed_origins: Vec<String> = std::iter::once(CHROMIUM_EXT_ID)
        .chain(extra_id.map(str::trim).filter(|id| *id != CHROMIUM_EXT_ID))
        .map(|id| format!("chrome-extension://{id}/"))
        .collect();
    std::fs::create_dir_all(&host_dir)?;

    let host_bin = resolve_host_binary()?;
    let manifest_path = host_dir.join(format!("{NATIVE_HOST_NAME}.json"));

    let manifest = json!({
        "name": NATIVE_HOST_NAME,
        "description": "CatchyAll Download Manager Native Messaging Host",
        "path": host_bin.to_string_lossy(),
        "type": "stdio",
        "allowed_origins": allowed_origins
    });

    std::fs::write(&manifest_path, serde_json::to_string_pretty(&manifest)?)?;
    Ok(manifest_path)
}

pub fn setup_firefox() -> Result<PathBuf> {
    let base = BaseDirs::new().context(t(
        "Cannot determine home directory",
        "Impossibile trovare la cartella home",
    ))?;
    let host_dir = base
        .home_dir()
        .join(".mozilla")
        .join("native-messaging-hosts");
    std::fs::create_dir_all(&host_dir)?;

    let host_bin = resolve_host_binary()?;
    let manifest_path = host_dir.join(format!("{NATIVE_HOST_NAME}.json"));

    let manifest = json!({
        "name": NATIVE_HOST_NAME,
        "description": "CatchyAll Download Manager Native Messaging Host",
        "path": host_bin.to_string_lossy(),
        "type": "stdio",
        "allowed_extensions": [FIREFOX_EXT_ID]
    });

    std::fs::write(&manifest_path, serde_json::to_string_pretty(&manifest)?)?;
    Ok(manifest_path)
}

pub fn install_desktop() -> Result<()> {
    let base = BaseDirs::new().context(t(
        "Cannot determine home directory",
        "Impossibile trovare la cartella home",
    ))?;
    let local_bin = base.home_dir().join(".local").join("bin");
    std::fs::create_dir_all(&local_bin)?;

    // Copy sibling binaries (catchyall, catchyalld, catchyall-host) into ~/.local/bin if running from target/
    if let Ok(exe) = std::env::current_exe()
        && let Some(src_dir) = exe.parent()
    {
        for bin_name in ["catchyall", "catchyalld", "catchyall-host"] {
            let src = src_dir.join(bin_name);
            let dst = local_bin.join(bin_name);
            if src.exists() && src != dst {
                let _ = std::fs::remove_file(&dst);
                std::fs::copy(&src, &dst).with_context(|| {
                    tr!(
                        "Failed to copy {} to {}",
                        "Impossibile copiare {} in {}",
                        src.display(),
                        dst.display()
                    )
                })?;
            }
        }
    }

    // Install SVG icon
    let icon_dir = base
        .data_local_dir()
        .join("icons")
        .join("hicolor")
        .join("scalable")
        .join("apps");
    std::fs::create_dir_all(&icon_dir)?;
    let icon_svg = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="#00d2a0"/>
      <stop offset="100%" stop-color="#0077cc"/>
    </linearGradient>
  </defs>
  <rect width="64" height="64" rx="14" fill="url(#g)"/>
  <path d="M32 14v24m0 0l-10-10m10 10l10-10M18 48h28" stroke="#ffffff" stroke-width="5" stroke-linecap="round" stroke-linejoin="round" fill="none"/>
</svg>
"##;
    std::fs::write(icon_dir.join("org.catchyall.CatchyAll.svg"), icon_svg)?;

    // Install .desktop entry (NO autostart!)
    let apps_dir = base.data_local_dir().join("applications");
    std::fs::create_dir_all(&apps_dir)?;
    let bin_path = local_bin.join("catchyall");
    let desktop_entry = format!(
        "[Desktop Entry]\n\
         Type=Application\n\
         Name=CatchyAll\n\
         Comment=Modern Rust Wayland Download Manager\n\
         Exec={}\n\
         Icon=org.catchyall.CatchyAll\n\
         Terminal=false\n\
         Categories=Network;FileTransfer;\n\
         StartupWMClass=org.catchyall.CatchyAll\n",
        bin_path.display()
    );
    std::fs::write(
        apps_dir.join("org.catchyall.CatchyAll.desktop"),
        desktop_entry,
    )?;

    remove_old_install(&base, &local_bin);
    update_old_browser_links();
    Ok(())
}

fn resolve_host_binary() -> Result<PathBuf> {
    if let Some(base) = BaseDirs::new() {
        let installed = base.home_dir().join(".local/bin/catchyall-host");
        if installed.exists() {
            return Ok(installed);
        }
    }
    if Path::new("/usr/bin/catchyall-host").exists() {
        return Ok(PathBuf::from("/usr/bin/catchyall-host"));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("catchyall-host");
        if sibling.exists() {
            return Ok(sibling);
        }
    }
    Ok(Path::new("catchyall-host").to_path_buf())
}
