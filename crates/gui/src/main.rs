mod app;
mod desktop_bus;
mod i18n;
mod ipc_client;
mod mcp;
mod setup;
mod tray;

use anyhow::{Result, anyhow};
use app::CachyAllApp;
use cachyall_core::{
    AddDownloadParams, AppPaths, DownloadHeaders, DownloadKind, IpcRequest, IpcResponse,
    MediaOptions,
};
use std::path::PathBuf;

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "cachyall=info".into()),
        )
        .init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(cmd) = args.first().map(|s| s.as_str()) {
        match cmd {
            "setup-brave" | "setup-chrome" | "setup-chromium" | "setup-vivaldi" => {
                let browser = cmd.trim_start_matches("setup-");
                let ext_id = args
                    .windows(2)
                    .find(|w| w[0] == "--ext-id")
                    .map(|w| w[1].as_str())
                    .or_else(|| {
                        args.get(1)
                            .map(|s| s.as_str())
                            .filter(|s| !s.starts_with('-'))
                    });

                let Some(ext_id) = ext_id else {
                    eprintln!("Uso: cachyall {cmd} --ext-id <EXTENSION_ID>");
                    std::process::exit(1);
                };
                let manifest = setup::setup_chromium_family(browser, ext_id)?;
                println!(
                    "Native Messaging Host registrato per {browser} in:\n{}",
                    manifest.display()
                );
                return Ok(());
            }
            "setup-firefox" => {
                let manifest = setup::setup_firefox()?;
                println!(
                    "Native Messaging Host registrato per Firefox / Zen in:\n{}",
                    manifest.display()
                );
                return Ok(());
            }
            "install-desktop" => {
                setup::install_desktop()?;
                println!(
                    "CachyAll installato in ~/.local/bin e nel menu applicazioni di KDE Plasma."
                );
                return Ok(());
            }
            "add" => {
                return run_cli_add(&args[1..]);
            }
            "status" => {
                return run_cli_status();
            }
            "pause-all" => {
                return run_cli_simple(IpcRequest::PauseAll, "Tutti i download messi in pausa.");
            }
            "resume-all" => {
                return run_cli_simple(IpcRequest::ResumeAll, "Tutti i download ripresi.");
            }
            "quit" | "stop" => {
                return run_cli_simple(IpcRequest::Shutdown, "Daemon cachyalld arrestato.");
            }
            "mcp" => {
                return mcp::run_mcp_server();
            }
            "--help" | "-h" => {
                print_help();
                return Ok(());
            }
            _ => {}
        }
    }

    let paths = AppPaths::discover();
    ipc_client::ensure_daemon_running(&paths)?;

    iced::daemon(CachyAllApp::title, CachyAllApp::update, CachyAllApp::view)
        .subscription(CachyAllApp::subscription)
        .theme(CachyAllApp::theme)
        .run_with(move || CachyAllApp::new(paths))?;

    Ok(())
}

fn print_help() {
    println!("CachyAll — Modern Rust Wayland Download Manager");
    println!();
    println!("Uso:");
    println!("  cachyall                                    Avvia la GUI Wayland + tray KDE");
    println!("  cachyall add <URL> [--dir PATH] [--paused] [--checksum HASH]");
    println!("                                              Aggiunge un download da terminale");
    println!("  cachyall status                             Mostra i download attivi/parziali");
    println!("  cachyall pause-all                          Mette in pausa tutti i download");
    println!("  cachyall resume-all                         Riprende tutti i download");
    println!("  cachyall quit                               Arresta il daemon cachyalld");
    println!(
        "  cachyall mcp                                Avvia il server MCP via stdio (per AI)"
    );
    println!("  cachyall install-desktop                    Installa binari, icona e voce KDE");
    println!("  cachyall setup-brave --ext-id <ID>          Collega l'estensione Brave");
    println!("  cachyall setup-chrome --ext-id <ID>         Collega l'estensione Chrome");
    println!("  cachyall setup-chromium --ext-id <ID>       Collega l'estensione Chromium");
    println!("  cachyall setup-vivaldi --ext-id <ID>        Collega l'estensione Vivaldi");
    println!("  cachyall setup-firefox                      Collega l'estensione Firefox / Zen");
}

fn run_cli_simple(req: IpcRequest, ok_msg: &str) -> Result<()> {
    let paths = AppPaths::discover();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        match ipc_client::send_request(&paths.socket_path, &req).await? {
            IpcResponse::Error { message } => Err(anyhow!(message)),
            _ => {
                println!("{ok_msg}");
                Ok(())
            }
        }
    })
}

fn run_cli_status() -> Result<()> {
    let paths = AppPaths::discover();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        match ipc_client::send_request(&paths.socket_path, &IpcRequest::GetState).await {
            Ok(IpcResponse::State { downloads, .. }) => {
                if downloads.is_empty() {
                    println!("Nessun download attivo o parziale.");
                    return Ok(());
                }
                for d in downloads {
                    let pct = match d.total_size {
                        Some(t) if t > 0 => {
                            format!("{:.1}%", (d.downloaded_bytes as f64 / t as f64) * 100.0)
                        }
                        _ => "--".into(),
                    };
                    println!(
                        "[{:?}] {} | {} | {:.1} KB/s | {}",
                        d.status,
                        pct,
                        d.filename,
                        d.speed_bps as f64 / 1024.0,
                        d.dest_dir.display()
                    );
                }
                Ok(())
            }
            Ok(IpcResponse::Error { message }) => Err(anyhow!(message)),
            Ok(_) => Err(anyhow!("Risposta inattesa dal daemon")),
            Err(_) => {
                println!("cachyalld non è in esecuzione.");
                Ok(())
            }
        }
    })
}

fn run_cli_add(args: &[String]) -> Result<()> {
    let mut url: Option<String> = None;
    let mut dest_dir: Option<PathBuf> = None;
    let mut paused = false;
    let mut checksum: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--dir" | "-d" => {
                if let Some(p) = args.get(i + 1) {
                    dest_dir = Some(PathBuf::from(p));
                    i += 1;
                }
            }
            "--paused" | "-p" => paused = true,
            "--checksum" | "-c" => {
                if let Some(c) = args.get(i + 1) {
                    checksum = Some(c.clone());
                    i += 1;
                }
            }
            other if !other.starts_with('-') && url.is_none() => {
                url = Some(other.to_string());
            }
            _ => {}
        }
        i += 1;
    }

    let url = url.ok_or_else(|| anyhow!("Specifica un URL: cachyall add <URL>"))?;
    let paths = AppPaths::discover();
    ipc_client::ensure_daemon_running(&paths)?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let is_media = cachyall_core::ytdlp::is_media_url(&url);
        let params = AddDownloadParams {
            url: url.clone(),
            filename: None,
            dest_dir,
            headers: DownloadHeaders::default(),
            start_immediately: !paused,
            probe: None,
            confirmation_id: None,
            kind: if is_media {
                DownloadKind::Media
            } else {
                DownloadKind::Http
            },
            media_options: if is_media {
                Some(MediaOptions::default())
            } else {
                None
            },
            expected_checksum: checksum,
            file_password: None,
        };
        match ipc_client::send_request(&paths.socket_path, &IpcRequest::AddDownload { params })
            .await?
        {
            IpcResponse::Added { id } => {
                println!("Download aggiunto (ID: {id}).");
                Ok(())
            }
            IpcResponse::Error { message } => Err(anyhow!(message)),
            _ => Ok(()),
        }
    })
}
