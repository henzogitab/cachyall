use anyhow::{Context, Result};
use cachyall_core::i18n::t;
use cachyall_core::tr;
use directories::BaseDirs;
use serde_json::json;
use std::path::{Path, PathBuf};

pub const NATIVE_HOST_NAME: &str = "org.cachyall.host";
/// Set by the `key` in browser-ext/manifest.json, whatever folder it is loaded from.
pub const CHROMIUM_EXT_ID: &str = "fekcabliiaehblgpeaniohhglididggo";
pub const FIREFOX_EXT_ID: &str = "cachyall@cachyall.org";

/// `extra_id`: a copy of the extension with another identifier.
pub fn setup_chromium_family(browser: &str, extra_id: Option<&str>) -> Result<PathBuf> {
    let base = BaseDirs::new().context(t(
        "Cannot determine home directory",
        "Impossibile trovare la cartella home",
    ))?;
    let host_dir = match browser {
        "brave" => base
            .config_dir()
            .join("BraveSoftware")
            .join("Brave-Browser")
            .join("NativeMessagingHosts"),
        "chrome" => base
            .config_dir()
            .join("google-chrome")
            .join("NativeMessagingHosts"),
        "chromium" => base
            .config_dir()
            .join("chromium")
            .join("NativeMessagingHosts"),
        "vivaldi" => base
            .config_dir()
            .join("vivaldi")
            .join("NativeMessagingHosts"),
        other => anyhow::bail!(tr!(
            "Unsupported browser: {other}",
            "Browser non supportato: {other}"
        )),
    };
    let allowed_origins: Vec<String> = std::iter::once(CHROMIUM_EXT_ID)
        .chain(extra_id.map(str::trim).filter(|id| *id != CHROMIUM_EXT_ID))
        .map(|id| format!("chrome-extension://{id}/"))
        .collect();
    std::fs::create_dir_all(&host_dir)?;

    let host_bin = resolve_host_binary()?;
    let manifest_path = host_dir.join(format!("{NATIVE_HOST_NAME}.json"));

    let manifest = json!({
        "name": NATIVE_HOST_NAME,
        "description": "CachyAll Download Manager Native Messaging Host",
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
        "description": "CachyAll Download Manager Native Messaging Host",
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

    // Copy sibling binaries (cachyall, cachyalld, cachyall-host) into ~/.local/bin if running from target/
    if let Ok(exe) = std::env::current_exe()
        && let Some(src_dir) = exe.parent()
    {
        for bin_name in ["cachyall", "cachyalld", "cachyall-host"] {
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
    std::fs::write(icon_dir.join("org.cachyall.CachyAll.svg"), icon_svg)?;

    // Install .desktop entry (NO autostart!)
    let apps_dir = base.data_local_dir().join("applications");
    std::fs::create_dir_all(&apps_dir)?;
    let bin_path = local_bin.join("cachyall");
    let desktop_entry = format!(
        "[Desktop Entry]\n\
         Type=Application\n\
         Name=CachyAll\n\
         Comment=Modern Rust Wayland Download Manager\n\
         Exec={}\n\
         Icon=org.cachyall.CachyAll\n\
         Terminal=false\n\
         Categories=Network;FileTransfer;\n\
         StartupWMClass=org.cachyall.CachyAll\n",
        bin_path.display()
    );
    std::fs::write(
        apps_dir.join("org.cachyall.CachyAll.desktop"),
        desktop_entry,
    )?;

    Ok(())
}

fn resolve_host_binary() -> Result<PathBuf> {
    if let Some(base) = BaseDirs::new() {
        let installed = base.home_dir().join(".local/bin/cachyall-host");
        if installed.exists() {
            return Ok(installed);
        }
    }
    if Path::new("/usr/bin/cachyall-host").exists() {
        return Ok(PathBuf::from("/usr/bin/cachyall-host"));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("cachyall-host");
        if sibling.exists() {
            return Ok(sibling);
        }
    }
    Ok(Path::new("cachyall-host").to_path_buf())
}
