use anyhow::{Context, Result};
use cachyall_core::config::validate_http_url;
use cachyall_core::{
    AppPaths, DaemonEvent, DownloadEngine, DownloadHeaders, IpcRequest, IpcResponse,
    PendingConfirmation,
};
use std::collections::VecDeque;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Mutex, Notify};
use tracing::{error, info, warn};
use uuid::Uuid;

const MAX_IPC_LINE_BYTES: u64 = 1024 * 1024; // 1 MiB max per IPC line
const MAX_PENDING_CONFIRMATIONS: usize = 50;

struct DaemonState {
    engine: Arc<DownloadEngine>,
    pending_confirmations: Mutex<VecDeque<PendingConfirmation>>,
    shutdown_notify: Notify,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "cachyalld=info,cachyall_core=info".into()),
        )
        .init();

    let paths = AppPaths::discover();
    paths.ensure_dirs()?;

    // If another daemon is already alive on the socket, exit cleanly
    if paths.socket_path.exists() {
        if UnixStream::connect(&paths.socket_path).await.is_ok() {
            info!(
                "cachyalld is already running at {}",
                paths.socket_path.display()
            );
            return Ok(());
        }
        let _ = std::fs::remove_file(&paths.socket_path);
    }

    let engine = DownloadEngine::new(&paths)?;
    let listener = UnixListener::bind(&paths.socket_path)
        .with_context(|| format!("Failed to bind Unix socket {}", paths.socket_path.display()))?;
    let _ = std::fs::set_permissions(&paths.socket_path, std::fs::Permissions::from_mode(0o600));

    info!("cachyalld listening on {}", paths.socket_path.display());

    let state = Arc::new(DaemonState {
        engine,
        pending_confirmations: Mutex::new(VecDeque::new()),
        shutdown_notify: Notify::new(),
    });

    // Listen for SIGINT / SIGTERM
    let state_sig = Arc::clone(&state);
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");

        tokio::select! {
            _ = ctrl_c => {},
            _ = term.recv() => {},
        }
        info!("Received termination signal, shutting down cachyalld...");
        state_sig.shutdown_notify.notify_waiters();
    });

    loop {
        tokio::select! {
            _ = state.shutdown_notify.notified() => {
                break;
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _)) => {
                        let expected_uid = unsafe { libc::geteuid() };
                        match stream.peer_cred() {
                            Ok(cred) if cred.uid() == expected_uid => {
                                let st = Arc::clone(&state);
                                tokio::spawn(async move {
                                    if let Err(e) = handle_client(stream, st).await {
                                        warn!("IPC client ended: {e}");
                                    }
                                });
                            }
                            Ok(cred) => {
                                warn!("Rejected IPC client with mismatched UID {}", cred.uid());
                            }
                            Err(e) => {
                                warn!("Rejected IPC client (peer_cred failed): {e}");
                            }
                        }
                    }
                    Err(e) => {
                        error!("Accept error: {e}");
                    }
                }
            }
        }
    }

    state.engine.emit_event(DaemonEvent::ShuttingDown);
    state.engine.shutdown().await;
    let _ = std::fs::remove_file(&paths.socket_path);
    info!("cachyalld stopped cleanly.");
    Ok(())
}

async fn handle_client(stream: UnixStream, state: Arc<DaemonState>) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    loop {
        line.clear();
        let n = (&mut reader)
            .take(MAX_IPC_LINE_BYTES + 1)
            .read_line(&mut line)
            .await?;
        if n == 0 {
            break;
        }
        if n as u64 > MAX_IPC_LINE_BYTES {
            let resp = IpcResponse::Error {
                message: "IPC request exceeds maximum allowed size".into(),
            };
            let _ = write_json_line(&mut write_half, &resp).await;
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let req: IpcRequest = match serde_json::from_str(trimmed) {
            Ok(r) => r,
            Err(e) => {
                let resp = IpcResponse::Error {
                    message: format!("Invalid request JSON: {e}"),
                };
                write_json_line(&mut write_half, &resp).await?;
                continue;
            }
        };

        if matches!(req, IpcRequest::Subscribe) {
            let mut rx = state.engine.subscribe();
            write_json_line(
                &mut write_half,
                &IpcResponse::Ok {
                    message: Some("subscribed".into()),
                },
            )
            .await?;

            // Push any already-pending confirmations right away so a freshly launched GUI never misses them
            {
                let pending = state.pending_confirmations.lock().await;
                for conf in pending.iter() {
                    let ev = DaemonEvent::ConfirmRequested {
                        confirmation: conf.clone(),
                    };
                    write_json_line(&mut write_half, &ev).await?;
                }
            }

            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        if write_json_line(&mut write_half, &ev).await.is_err() {
                            break;
                        }
                        if matches!(ev, DaemonEvent::ShuttingDown) {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            break;
        }

        let resp = process_request(req, &state).await;
        write_json_line(&mut write_half, &resp).await?;
    }

    Ok(())
}

async fn process_request(req: IpcRequest, state: &Arc<DaemonState>) -> IpcResponse {
    match req {
        IpcRequest::Ping => IpcResponse::Ok {
            message: Some("pong".into()),
        },
        IpcRequest::Subscribe => IpcResponse::Ok { message: None },
        IpcRequest::GetState => {
            let downloads = state.engine.snapshots().await;
            let settings = state.engine.get_settings().await;
            let post_queue_action = state.engine.get_post_queue_action().await;
            let privacy_unlocked = state.engine.is_privacy_unlocked().await;
            let vault_items = state.engine.list_vault().await.unwrap_or_default();
            let pending_confirmations = state
                .pending_confirmations
                .lock()
                .await
                .iter()
                .cloned()
                .collect();
            IpcResponse::State {
                downloads,
                settings,
                pending_confirmations,
                post_queue_action,
                privacy_unlocked,
                vault_items,
            }
        }
        IpcRequest::ProbeUrl { url, headers } => {
            if let Err(e) = validate_http_url(&url) {
                return IpcResponse::Error {
                    message: e.to_string(),
                };
            }
            if cachyall_core::ytdlp::is_media_url(&url) {
                let s = state.engine.get_settings().await;
                match tokio::time::timeout(
                    Duration::from_secs(20),
                    cachyall_core::ytdlp::probe_media(
                        &url,
                        &headers,
                        s.proxy_url.as_deref(),
                        s.ytdlp_cookies_browser.as_deref(),
                    ),
                )
                .await
                {
                    Ok(Ok(result)) => return IpcResponse::MediaProbe { result },
                    Ok(Err(e)) => {
                        return IpcResponse::Error {
                            message: e.to_string(),
                        };
                    }
                    Err(_) => {
                        return IpcResponse::Error {
                            message: "Analisi media (yt-dlp) scaduta".into(),
                        };
                    }
                }
            }
            match tokio::time::timeout(
                Duration::from_secs(10),
                state.engine.probe_url(&url, &headers),
            )
            .await
            {
                Ok(Ok(result)) => IpcResponse::Probe { result },
                Ok(Err(e)) => IpcResponse::Error {
                    message: e.to_string(),
                },
                Err(_) => IpcResponse::Error {
                    message: "Probe timed out".into(),
                },
            }
        }
        IpcRequest::ProbeMedia { url, headers } => {
            if let Err(e) = validate_http_url(&url) {
                return IpcResponse::Error {
                    message: e.to_string(),
                };
            }
            let s = state.engine.get_settings().await;
            match tokio::time::timeout(
                Duration::from_secs(20),
                cachyall_core::ytdlp::probe_media(
                    &url,
                    &headers,
                    s.proxy_url.as_deref(),
                    s.ytdlp_cookies_browser.as_deref(),
                ),
            )
            .await
            {
                Ok(Ok(result)) => IpcResponse::MediaProbe { result },
                Ok(Err(e)) => IpcResponse::Error {
                    message: e.to_string(),
                },
                Err(_) => IpcResponse::Error {
                    message: "Analisi media (yt-dlp) scaduta".into(),
                },
            }
        }
        IpcRequest::GrabLinks { urls, headers } => {
            let items = state.engine.grab_links(urls, headers).await;
            IpcResponse::Grabbed { items }
        }
        IpcRequest::InterceptFromBrowser { payload } => {
            if let Err(e) = validate_http_url(&payload.url) {
                return IpcResponse::Error {
                    message: e.to_string(),
                };
            }
            if state.pending_confirmations.lock().await.len() >= MAX_PENDING_CONFIRMATIONS {
                return IpcResponse::Error {
                    message: "Coda conferme piena (max 50 elementi). Conferma o annulla i download in attesa.".into(),
                };
            }
            let headers = DownloadHeaders {
                cookie: payload.cookie,
                referer: payload.referer,
                user_agent: payload.user_agent,
            };

            let settings = state.engine.get_settings().await;
            let is_media = payload.is_media || cachyall_core::ytdlp::is_media_url(&payload.url);

            if is_media {
                let media_probe = tokio::time::timeout(
                    Duration::from_secs(15),
                    cachyall_core::ytdlp::probe_media(
                        &payload.url,
                        &headers,
                        settings.proxy_url.as_deref(),
                        settings.ytdlp_cookies_browser.as_deref(),
                    ),
                )
                .await
                .ok()
                .and_then(|r| r.ok());

                let probe_title = media_probe
                    .as_ref()
                    .map(|m| m.title.clone())
                    .filter(|t| !is_generic_media_title(t));
                let tab_title = payload.page_title.filter(|s| !s.trim().is_empty());

                // For direct CDN stream URLs (.m3u8, .mpd, .mp4, .webm), yt-dlp only sees the CDN
                // path (e.g. "master" or "240p.av1.mp4"), so always prefer the browser tab title
                // just like Video DownloadHelper does.
                let suggested_filename = if is_direct_stream_url(&payload.url) {
                    tab_title
                        .or(probe_title)
                        .or(payload.filename.filter(|s| !s.trim().is_empty()))
                        .unwrap_or_else(|| cachyall_core::engine::filename_from_url(&payload.url))
                } else {
                    probe_title
                        .or(tab_title)
                        .or(media_probe.as_ref().map(|m| m.title.clone()))
                        .or(payload.filename.filter(|s| !s.trim().is_empty()))
                        .unwrap_or_else(|| cachyall_core::engine::filename_from_url(&payload.url))
                };

                let clean_name = cachyall_core::engine::sanitize_filename(&suggested_filename);
                let dest_dir = cachyall_core::config::suggest_dest_dir(
                    &clean_name,
                    true,
                    Some(cachyall_core::MediaMode::VideoAudio),
                    &settings,
                );

                let confirmation = PendingConfirmation {
                    request_id: Uuid::new_v4(),
                    url: payload.url,
                    suggested_filename: clean_name,
                    dest_dir,
                    headers,
                    probe: None,
                    is_media: true,
                    media_probe,
                };

                state
                    .pending_confirmations
                    .lock()
                    .await
                    .push_back(confirmation.clone());

                state
                    .engine
                    .emit_event(DaemonEvent::ConfirmRequested { confirmation });

                return IpcResponse::Ok {
                    message: Some("queued_for_media_confirmation".into()),
                };
            }

            let probe = tokio::time::timeout(
                Duration::from_secs(6),
                state.engine.probe_url(&payload.url, &headers),
            )
            .await
            .ok()
            .and_then(|r| r.ok());

            let browser_name = payload
                .filename
                .filter(|s| !s.trim().is_empty())
                .filter(|s| !cachyall_core::engine::is_dynamic_script_name(s));
            let probe_name = probe
                .as_ref()
                .map(|p| p.filename.clone())
                .filter(|s| !s.trim().is_empty() && s != "download.bin")
                .filter(|s| !cachyall_core::engine::is_dynamic_script_name(s));

            // Prefer Brave's resolved filename from onDeterminingFilename (Content-Disposition)
            let suggested_filename = browser_name
                .or(probe_name)
                .unwrap_or_else(|| cachyall_core::engine::filename_from_url(&payload.url));

            // If probe failed or missed total_size, preserve total_bytes reported by Brave
            let probe = match (probe, payload.total_bytes) {
                (Some(mut p), Some(tb)) => {
                    if p.total_size.is_none() {
                        p.total_size = Some(tb);
                    }
                    Some(p)
                }
                (Some(p), None) => Some(p),
                (None, Some(tb)) => Some(cachyall_core::ProbeResult {
                    url: payload.url.clone(),
                    final_url: payload.url.clone(),
                    filename: suggested_filename.clone(),
                    total_size: Some(tb),
                    supports_ranges: false,
                    etag: None,
                    last_modified: None,
                    content_type: None,
                }),
                (None, None) => None,
            };

            let clean_name = cachyall_core::engine::sanitize_filename(&suggested_filename);
            let dest_dir =
                cachyall_core::config::suggest_dest_dir(&clean_name, false, None, &settings);

            let confirmation = PendingConfirmation {
                request_id: Uuid::new_v4(),
                url: probe
                    .as_ref()
                    .map(|p| p.final_url.clone())
                    .unwrap_or(payload.url),
                suggested_filename: clean_name,
                dest_dir,
                headers,
                probe,
                is_media: false,
                media_probe: None,
            };

            state
                .pending_confirmations
                .lock()
                .await
                .push_back(confirmation.clone());

            state
                .engine
                .emit_event(DaemonEvent::ConfirmRequested { confirmation });

            IpcResponse::Ok {
                message: Some("queued_for_confirmation".into()),
            }
        }
        IpcRequest::DismissConfirmation { request_id } => {
            state
                .pending_confirmations
                .lock()
                .await
                .retain(|c| c.request_id != request_id);
            IpcResponse::Ok { message: None }
        }
        IpcRequest::AddDownload { params } => {
            if let Some(conf_id) = params.confirmation_id {
                state
                    .pending_confirmations
                    .lock()
                    .await
                    .retain(|c| c.request_id != conf_id);
            }
            match state.engine.add_download(params).await {
                Ok(id) => IpcResponse::Added { id },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::Pause { id } => match state.engine.pause(id).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::Resume { id } => match state.engine.resume(id).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::Cancel { id } => match state.engine.cancel(id).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::PauseAll => match state.engine.pause_all().await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::ResumeAll => match state.engine.resume_all().await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::ReleaseVault { mount } => match state.engine.release_vault(&mount).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::RetryErrors => match state.engine.retry_errors().await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::SetFilePassword { id, password } => {
            match state.engine.set_file_password(id, password).await {
                Ok(()) => IpcResponse::Ok { message: None },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::UpdateLink {
            id,
            new_url,
            headers,
        } => match state.engine.update_link(id, new_url, headers).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::UpdateSettings { settings } => {
            match state.engine.update_settings(settings).await {
                Ok(()) => IpcResponse::Ok { message: None },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::SetPriority { id, delta } => match state.engine.set_priority(id, delta).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::SetPostQueueAction { action } => {
            state.engine.set_post_queue_action(action).await;
            IpcResponse::Ok { message: None }
        }
        IpcRequest::TestDebrid { config } => match state.engine.test_debrid(&config).await {
            Ok(msg) => IpcResponse::Ok { message: Some(msg) },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::SetPrivacyMode {
            mode,
            passphrase,
            unlock_existing_vault,
        } => match state
            .engine
            .set_privacy_mode(mode, passphrase, unlock_existing_vault)
            .await
        {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::ChangeMasterPassphrase {
            current_passphrase,
            new_passphrase,
        } => match state
            .engine
            .change_master_passphrase(current_passphrase, new_passphrase)
            .await
        {
            Ok(migrated) => IpcResponse::Ok {
                message: Some(if migrated > 0 {
                    format!("Master Passphrase aggiornata ({migrated} elementi Vault ri-cifrati)")
                } else {
                    "Master Passphrase aggiornata con successo".into()
                }),
            },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::ResetMasterPassphrase {
            current_passphrase,
            unlock_existing_vault,
        } => match state
            .engine
            .reset_master_passphrase(current_passphrase, unlock_existing_vault)
            .await
        {
            Ok(unlocked) => IpcResponse::Ok {
                message: Some(if unlocked > 0 {
                    format!("Master Passphrase eliminata ({unlocked} elementi Vault ripristinati)")
                } else {
                    "Master Passphrase eliminata: puoi impostarne una nuova quando vuoi".into()
                }),
            },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::UnlockPrivacySession { passphrase } => {
            match state.engine.unlock_privacy_session(passphrase).await {
                Ok(()) => IpcResponse::Ok { message: None },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::LockPrivacySession => {
            state.engine.lock_privacy_session().await;
            IpcResponse::Ok { message: None }
        }
        IpcRequest::ScreenLocked => {
            state.engine.screen_locked().await;
            IpcResponse::Ok { message: None }
        }
        IpcRequest::ListVault => match state.engine.list_vault().await {
            Ok(items) => IpcResponse::VaultList {
                items,
                privacy_unlocked: state.engine.is_privacy_unlocked().await,
            },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::UnlockVaultItem { id, passphrase } => {
            match state.engine.unlock_vault_item(id, passphrase).await {
                Ok(p) => IpcResponse::Ok {
                    message: Some(p.to_string_lossy().to_string()),
                },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::UnlockAllVault => match state.engine.unlock_all_vault().await {
            Ok(n) => IpcResponse::Ok {
                message: Some(format!("{n}")),
            },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::DeleteVaultItem { id } => match state.engine.delete_vault_item(id).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::Shutdown => {
            state.shutdown_notify.notify_waiters();
            IpcResponse::Ok {
                message: Some("shutting_down".into()),
            }
        }
    }
}

fn is_direct_stream_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    [
        ".m3u8", ".mpd", ".mp4", ".webm", ".mkv", ".mp3", ".m4a", ".opus",
    ]
    .iter()
    .any(|ext| lower.contains(ext))
}

fn is_generic_media_title(title: &str) -> bool {
    let t = title.trim().to_ascii_lowercase();
    if t.is_empty() {
        return true;
    }
    matches!(
        t.as_str(),
        "master"
            | "index"
            | "playlist"
            | "manifest"
            | "video"
            | "stream"
            | "media"
            | "hls"
            | "dash"
    ) || t.starts_with("index-")
        || t.starts_with("master-")
        || t.starts_with("chunklist")
        || t.starts_with("playlist-")
}

async fn write_json_line<T: serde::Serialize>(
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    val: &T,
) -> Result<()> {
    let mut data = serde_json::to_string(val)?;
    data.push('\n');
    writer.write_all(data.as_bytes()).await?;
    writer.flush().await?;
    Ok(())
}
