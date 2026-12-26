mod app;
mod desktop_bus;
mod ipc_client;
mod mcp;
mod player;
mod setup;
mod tray;

use anyhow::{Result, anyhow};
use app::CatchyAllApp;
use catchyall_core::db::Database;
use catchyall_core::i18n::{set_language, t};
use catchyall_core::tr;
use catchyall_core::{
    AddDownloadParams, AppPaths, DownloadHeaders, DownloadKind, IpcRequest, IpcResponse,
    MediaOptions,
};
use std::path::PathBuf;

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "catchyall=info".into()),
        )
        .init();

    let paths = AppPaths::discover();
    set_language(Database::saved_language(
        &catchyall_core::renamed::readable_db(&paths),
    ));
    if std::env::args()
        .next()
        .is_some_and(|a| a.ends_with("/cachyall") || a == "cachyall")
    {
        eprintln!(
            "{}",
            t(
                "CachyAll is now called CatchyAll: from now on use the command `catchyall`.",
                "CachyAll ora si chiama CatchyAll: d'ora in poi usa il comando `catchyall`."
            )
        );
    }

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

                let manifest = setup::setup_chromium_family(browser, ext_id)?;
                println!(
                    "{}",
                    tr!(
                        "Native Messaging Host registered for {browser} in:\n{}",
                        "Native Messaging Host registrato per {browser} in:\n{}",
                        manifest.display()
                    )
                );
                return Ok(());
            }
            "setup-firefox" => {
                let manifest = setup::setup_firefox()?;
                println!(
                    "{}",
                    tr!(
                        "Native Messaging Host registered for Firefox / Zen in:\n{}",
                        "Native Messaging Host registrato per Firefox / Zen in:\n{}",
                        manifest.display()
                    )
                );
                return Ok(());
            }
            "install-desktop" => {
                setup::install_desktop()?;
                println!(
                    "{}",
                    t(
                        "CatchyAll installed in ~/.local/bin and in the applications menu.",
                        "CatchyAll installato in ~/.local/bin e nel menu applicazioni di KDE Plasma."
                    )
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
                return run_cli_simple(
                    IpcRequest::PauseAll,
                    t("All downloads paused.", "Tutti i download messi in pausa."),
                );
            }
            "resume-all" => {
                return run_cli_simple(
                    IpcRequest::ResumeAll,
                    t("All downloads resumed.", "Tutti i download ripresi."),
                );
            }
            "quit" | "stop" => {
                if std::os::unix::net::UnixStream::connect(&paths.socket_path).is_err() {
                    println!(
                        "{}",
                        t(
                            "CatchyAll is not running.",
                            "CatchyAll non è in esecuzione."
                        )
                    );
                    return Ok(());
                }
                return run_cli_simple(
                    IpcRequest::Shutdown,
                    t("catchyalld daemon stopped.", "Daemon catchyalld arrestato."),
                );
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

    setup::update_old_browser_links();
    ipc_client::ensure_daemon_running(&paths)?;

    iced::daemon(
        CatchyAllApp::title,
        CatchyAllApp::update,
        CatchyAllApp::view,
    )
    .subscription(CatchyAllApp::subscription)
    .theme(CatchyAllApp::theme)
    .run_with(move || CatchyAllApp::new(paths))?;

    Ok(())
}

fn print_help() {
    println!("CatchyAll — Modern Rust Wayland Download Manager");
    println!();
    println!("{}", t("Usage:", "Uso:"));
    println!(
        "{}",
        t(
            "  catchyall                                    Starts the interface and the tray icon",
            "  catchyall                                    Avvia la GUI Wayland + tray KDE"
        )
    );
    println!("  catchyall add <URL> [--dir PATH] [--paused] [--checksum HASH]");
    println!(
        "{}",
        t(
            "                                              Adds a download from the terminal",
            "                                              Aggiunge un download da terminale"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall status                             Shows active and partial downloads",
            "  catchyall status                             Mostra i download attivi/parziali"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall pause-all                          Pauses all downloads",
            "  catchyall pause-all                          Mette in pausa tutti i download"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall resume-all                         Resumes all downloads",
            "  catchyall resume-all                         Riprende tutti i download"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall quit                               Stops the catchyalld daemon",
            "  catchyall quit                               Arresta il daemon catchyalld"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall mcp                                Starts the MCP server on stdio (for AI)",
            "  catchyall mcp                                Avvia il server MCP via stdio (per AI)"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall install-desktop                    Installs binaries, icon and menu entry",
            "  catchyall install-desktop                    Installa binari, icona e voce KDE"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall setup-brave                        Connects the Brave extension",
            "  catchyall setup-brave                        Collega l'estensione Brave"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall setup-chrome                       Connects the Chrome extension",
            "  catchyall setup-chrome                       Collega l'estensione Chrome"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall setup-chromium                     Connects the Chromium extension",
            "  catchyall setup-chromium                     Collega l'estensione Chromium"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall setup-vivaldi                      Connects the Vivaldi extension",
            "  catchyall setup-vivaldi                      Collega l'estensione Vivaldi"
        )
    );
    println!(
        "{}",
        t(
            "  catchyall setup-firefox                      Connects the Firefox / Zen extension",
            "  catchyall setup-firefox                      Collega l'estensione Firefox / Zen"
        )
    );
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
                    println!(
                        "{}",
                        t(
                            "No active or partial downloads.",
                            "Nessun download attivo o parziale."
                        )
                    );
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
            Ok(_) => Err(anyhow!(t(
                "Unexpected reply from the daemon",
                "Risposta inattesa dal daemon"
            ))),
            Err(_) => {
                println!(
                    "{}",
                    t(
                        "catchyalld is not running.",
                        "catchyalld non è in esecuzione."
                    )
                );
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

    let url = url.ok_or_else(|| {
        anyhow!(t(
            "Give a URL: catchyall add <URL>",
            "Specifica un URL: catchyall add <URL>"
        ))
    })?;
    let paths = AppPaths::discover();
    ipc_client::ensure_daemon_running(&paths)?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let is_media = catchyall_core::ytdlp::is_media_url(&url);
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
            privacy: None,
        };
        match ipc_client::send_request(&paths.socket_path, &IpcRequest::AddDownload { params })
            .await?
        {
            IpcResponse::Added { id } => {
                println!(
                    "{}",
                    tr!(
                        "Download added (ID: {id}).",
                        "Download aggiunto (ID: {id})."
                    )
                );
                Ok(())
            }
            IpcResponse::Error { message } => Err(anyhow!(message)),
            _ => Ok(()),
        }
    })
}
