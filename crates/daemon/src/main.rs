mod follow_timer;
mod metered;

use anyhow::{Context, Result};
use catchyall_core::config::validate_http_url;
use catchyall_core::i18n::t;
use catchyall_core::tr;
use catchyall_core::{
    AppPaths, DaemonEvent, DownloadEngine, GuiAction, IpcRequest, IpcResponse, PendingConfirmation,
};
use std::collections::VecDeque;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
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
    /// Interfaces currently connected.
    gui_count: AtomicUsize,
    /// Requests from the browser to show in the first interface that connects.
    pending_actions: Mutex<Vec<GuiAction>>,
    /// Last time an interface was expected to open by itself.
    gui_expected: std::sync::Mutex<Option<Instant>>,
}

impl DaemonState {
    /// True if whoever is asking should open the interface. Not repeated while one is starting.
    fn needs_gui(&self) -> bool {
        if self.gui_count.load(Ordering::SeqCst) > 0 {
            return false;
        }
        let mut expected = self.gui_expected.lock().unwrap();
        if expected.is_some_and(|t| t.elapsed() < Duration::from_secs(10)) {
            return false;
        }
        *expected = Some(Instant::now());
        true
    }
}

/// Reply that tells the native host to open the interface.
const GUI_CLOSED: &str = "gui_closed";

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "catchyalld=info,catchyall_core=info".into()),
        )
        .init();

    // Started by the timer: check the followed links, finish the downloads and exit
    let once = std::env::args().any(|a| a == "--once");

    let paths = AppPaths::discover();
    follow_timer::remove_old();
    catchyall_core::renamed::move_old_data(&paths)?;
    paths.ensure_dirs()?;

    // If another daemon is already alive on the socket, exit cleanly
    if paths.socket_path.exists() {
        if UnixStream::connect(&paths.socket_path).await.is_ok() {
            info!(
                "catchyalld is already running at {}",
                paths.socket_path.display()
            );
            return Ok(());
        }
        let _ = std::fs::remove_file(&paths.socket_path);
    }

    let engine = DownloadEngine::open(&paths, once)?;
    let listener = UnixListener::bind(&paths.socket_path)
        .with_context(|| format!("Failed to bind Unix socket {}", paths.socket_path.display()))?;
    let _ = std::fs::set_permissions(&paths.socket_path, std::fs::Permissions::from_mode(0o600));

    info!("catchyalld listening on {}", paths.socket_path.display());

    let state = Arc::new(DaemonState {
        engine,
        pending_confirmations: Mutex::new(VecDeque::new()),
        shutdown_notify: Notify::new(),
        gui_count: AtomicUsize::new(0),
        pending_actions: Mutex::new(Vec::new()),
        // Normally the daemon is started by an interface that is about to connect
        gui_expected: std::sync::Mutex::new((!once).then(Instant::now)),
    });

    tokio::spawn(follow_events(Arc::clone(&state.engine)));
    if once {
        tokio::spawn(exit_when_idle(Arc::clone(&state)));
    }

    tokio::spawn(watch_metered(Arc::clone(&state.engine)));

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
        info!("Received termination signal, shutting down catchyalld...");
        state_sig.shutdown_notify.notify_one();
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
    info!("catchyalld stopped cleanly.");
    Ok(())
}

/// Keeps the system timer aligned with the followed links, and announces the news.
async fn follow_events(engine: Arc<DownloadEngine>) {
    let mut events = engine.subscribe();
    let mut follows = engine.list_follows().ok();
    loop {
        if let Some(items) = follows.take() {
            let minutes = items
                .iter()
                .filter(|f| !f.paused)
                .map(|f| f.interval_minutes)
                .min();
            match tokio::task::spawn_blocking(move || follow_timer::sync(minutes)).await {
                Ok(Err(e)) => warn!("Checks will only run while the app is open: {e:#}"),
                Ok(Ok(())) => {}
                Err(e) => warn!("Timer task failed: {e}"),
            }
        }
        match events.recv().await {
            Ok(DaemonEvent::FollowsUpdated { items }) => follows = Some(items),
            Ok(DaemonEvent::FollowNews {
                source,
                titles,
                started,
                private,
            }) => {
                let (summary, body) = news_text(&source, &titles, started, private);
                std::thread::spawn(move || notify(&summary, &body));
            }
            Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
            Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
        }
    }
}

fn news_text(source: &str, titles: &[String], started: bool, private: bool) -> (String, String) {
    let n = titles.len();
    let what = if n == 1 {
        t("1 new item", "1 novità").to_string()
    } else {
        tr!("{n} new items", "{n} novità")
    };
    let then = if started {
        t("Download started", "Download avviato")
    } else {
        t(
            "Paused: open CatchyAll and press Resume to download",
            "In pausa: apri CatchyAll e premi Riprendi per scaricare",
        )
    };
    if private {
        return (format!("CatchyAll: {what}"), then.into());
    }
    let mut lines: Vec<&str> = titles.iter().take(3).map(String::as_str).collect();
    if n > 3 {
        lines.push("…");
    }
    (
        format!("{source}: {what}"),
        format!("{}\n{then}", lines.join("\n")),
    )
}

fn notify(summary: &str, body: &str) {
    let Ok(conn) = dbus::blocking::Connection::new_session() else {
        return;
    };
    // Notifications accept some markup
    let body = body
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    let proxy = conn.with_proxy(
        "org.freedesktop.Notifications",
        "/org/freedesktop/Notifications",
        Duration::from_secs(3),
    );
    let _: Result<(u32,), _> = proxy.method_call(
        "org.freedesktop.Notifications",
        "Notify",
        (
            "CatchyAll",
            0u32,
            "org.catchyall.CatchyAll",
            summary,
            body,
            Vec::<String>::new(),
            dbus::arg::PropMap::new(),
            -1i32,
        ),
    );
}

/// Ends a daemon started by the timer once there is nothing left to do, unless an interface has
/// connected in the meantime.
async fn exit_when_idle(state: Arc<DaemonState>) {
    let mut idle_checks = 0;
    while idle_checks < 5 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if state.gui_count.load(Ordering::SeqCst) > 0 {
            return;
        }
        let waiting_for_user = !state.pending_confirmations.lock().await.is_empty()
            || !state.pending_actions.lock().await.is_empty();
        if waiting_for_user || state.engine.has_pending_work().await {
            idle_checks = 0;
        } else {
            idle_checks += 1;
        }
    }
    info!("Followed links checked, nothing left to do");
    state.shutdown_notify.notify_one();
}

/// Starts listening to NetworkManager the first time the metered rule is turned on.
async fn watch_metered(engine: Arc<DownloadEngine>) {
    let mut events = engine.subscribe();
    while !engine.get_settings().await.pause_on_metered {
        if let Err(tokio::sync::broadcast::error::RecvError::Closed) = events.recv().await {
            return;
        }
    }
    std::thread::spawn(move || metered::watch(|m| engine.set_metered(m)));
}

/// Counts the connected interfaces, however the connection ends.
struct ConnectedGui(Arc<DaemonState>);

impl ConnectedGui {
    fn new(state: &Arc<DaemonState>) -> Self {
        state.gui_count.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(state))
    }
}

impl Drop for ConnectedGui {
    fn drop(&mut self) {
        self.0.gui_count.fetch_sub(1, Ordering::SeqCst);
    }
}

/// `sent` if an interface is open, otherwise a request to open it.
fn browser_reply(state: &DaemonState, sent: &str) -> IpcResponse {
    let message = if state.needs_gui() { GUI_CLOSED } else { sent };
    IpcResponse::Ok {
        message: Some(message.into()),
    }
}

fn unit_reply(result: Result<()>) -> IpcResponse {
    match result {
        Ok(()) => IpcResponse::Ok { message: None },
        Err(e) => IpcResponse::Error {
            message: e.to_string(),
        },
    }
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
                message: t(
                    "IPC request exceeds maximum allowed size",
                    "Richiesta troppo grande",
                )
                .into(),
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
            let _connected = ConnectedGui::new(&state);
            state.engine.release_queue();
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

            if let Ok(items) = state.engine.list_follows() {
                write_json_line(&mut write_half, &DaemonEvent::FollowsUpdated { items }).await?;
            }
            for action in state.pending_actions.lock().await.drain(..) {
                write_json_line(&mut write_half, &DaemonEvent::GuiActionRequested { action })
                    .await?;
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

        // Following a link starts with a check that can be long: it stops if nobody waits for it
        let can_give_up = matches!(req, IpcRequest::AddFollow { .. });
        let resp = tokio::select! {
            resp = process_request(req, &state) => resp,
            () = disconnected(&mut reader), if can_give_up => break,
        };
        write_json_line(&mut write_half, &resp).await?;
    }

    Ok(())
}

/// Waits until the client closes the connection.
async fn disconnected(reader: &mut (impl AsyncBufReadExt + Unpin)) {
    if reader.fill_buf().await.is_ok_and(|data| !data.is_empty()) {
        std::future::pending::<()>().await;
    }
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
            if catchyall_core::ytdlp::is_media_url(&url) {
                match tokio::time::timeout(
                    Duration::from_secs(20),
                    state.engine.probe_media(&url, &headers),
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
                            message: t(
                                "Media analysis (yt-dlp) timed out",
                                "Analisi media (yt-dlp) scaduta",
                            )
                            .into(),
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
                    message: t("Probe timed out", "Analisi scaduta").into(),
                },
            }
        }
        IpcRequest::ProbeMedia { url, headers } => {
            if let Err(e) = validate_http_url(&url) {
                return IpcResponse::Error {
                    message: e.to_string(),
                };
            }
            match tokio::time::timeout(
                Duration::from_secs(20),
                state.engine.probe_media(&url, &headers),
            )
            .await
            {
                Ok(Ok(result)) => IpcResponse::MediaProbe { result },
                Ok(Err(e)) => IpcResponse::Error {
                    message: e.to_string(),
                },
                Err(_) => IpcResponse::Error {
                    message: t(
                        "Media analysis (yt-dlp) timed out",
                        "Analisi media (yt-dlp) scaduta",
                    )
                    .into(),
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
                    message: t("The confirmation queue is full (50 items at most). Confirm or cancel the waiting downloads.", "Coda conferme piena (max 50 elementi). Conferma o annulla i download in attesa.").into(),
                };
            }
            let mut payload = payload;
            let mut headers = payload.download_headers();

            let settings = state.engine.get_settings().await;
            let is_media = payload.is_media || catchyall_core::ytdlp::is_media_url(&payload.url);

            if is_media {
                let (probe, media_probe) = loop {
                    let probe = state.engine.probe_media_file(&payload.url, &headers).await;
                    if probe.is_some() {
                        break (probe, None);
                    }
                    let media_probe = tokio::time::timeout(
                        Duration::from_secs(15),
                        state.engine.probe_media(&payload.url, &headers),
                    )
                    .await
                    .ok()
                    .and_then(|r| r.ok());
                    match payload.fallback.take() {
                        // Nothing in the page: what it plays, seen by the browser
                        Some(played)
                            if media_probe.is_none()
                                // Of known sites it would only be a sound or an advertisement
                                && !catchyall_core::ytdlp::is_media_url(&payload.url)
                                && validate_http_url(&played.url).is_ok() =>
                        {
                            payload = *played;
                            headers = payload.download_headers();
                        }
                        _ => break (None, media_probe),
                    }
                };

                let probe_title = media_probe
                    .as_ref()
                    .map(|m| m.title.clone())
                    .filter(|t| !is_generic_media_title(t))
                    .map(|t| catchyall_core::engine::filename_from_title(&t));
                let tab_title = payload
                    .page_title
                    .filter(|s| !s.trim().is_empty())
                    .map(|t| catchyall_core::engine::filename_from_title(&t));

                // For direct CDN stream URLs (.m3u8, .mpd, .mp4, .webm), yt-dlp only sees the CDN
                // path (e.g. "master" or "240p.av1.mp4"), so always prefer the browser tab title
                // just like Video DownloadHelper does.
                let suggested_filename = if is_direct_stream_url(&payload.url) {
                    tab_title
                        .or(probe_title)
                        .or(payload.filename.filter(|s| !s.trim().is_empty()))
                        .unwrap_or_else(|| catchyall_core::engine::filename_from_url(&payload.url))
                } else {
                    probe_title
                        .or(tab_title)
                        .or(media_probe.as_ref().map(|m| m.title.clone()))
                        .or(payload.filename.filter(|s| !s.trim().is_empty()))
                        .unwrap_or_else(|| catchyall_core::engine::filename_from_url(&payload.url))
                };

                let clean_name = catchyall_core::engine::sanitize_filename(&suggested_filename);
                let dest_dir = catchyall_core::config::suggest_dest_dir(
                    &clean_name,
                    true,
                    Some(catchyall_core::MediaMode::VideoAudio),
                    &settings,
                );

                let confirmation = PendingConfirmation {
                    request_id: Uuid::new_v4(),
                    url: payload.url,
                    suggested_filename: clean_name,
                    dest_dir,
                    headers,
                    probe,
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

                return browser_reply(state, "queued_for_media_confirmation");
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
                .filter(|s| !catchyall_core::engine::is_dynamic_script_name(s));
            let probe_name = probe
                .as_ref()
                .map(|p| p.filename.clone())
                .filter(|s| !s.trim().is_empty() && s != "download.bin")
                .filter(|s| !catchyall_core::engine::is_dynamic_script_name(s));

            // Prefer Brave's resolved filename from onDeterminingFilename (Content-Disposition)
            // For a Metalink the browser only knows the name of the list of servers
            let is_list = probe
                .as_ref()
                .is_some_and(|p| p.checksum.is_some() || !p.mirrors.is_empty());
            let suggested_filename = browser_name
                .filter(|_| !is_list)
                .or(probe_name)
                .unwrap_or_else(|| catchyall_core::engine::filename_from_url(&payload.url));

            // If probe failed or missed total_size, preserve total_bytes reported by Brave
            let mut probe = match (probe, payload.total_bytes) {
                (Some(mut p), Some(tb)) => {
                    if p.total_size.is_none() {
                        p.total_size = Some(tb);
                    }
                    Some(p)
                }
                (Some(p), None) => Some(p),
                (None, Some(tb)) => Some(catchyall_core::ProbeResult {
                    url: payload.url.clone(),
                    final_url: payload.url.clone(),
                    filename: suggested_filename.clone(),
                    total_size: Some(tb),
                    supports_ranges: false,
                    etag: None,
                    last_modified: None,
                    content_type: None,
                    mirrors: Vec::new(),
                    checksum: None,
                }),
                (None, None) => None,
            };
            // Keep the link before redirects: a published checksum is next to that one
            if let (Some(p), Some(original)) = (&mut probe, payload.original_url)
                && validate_http_url(&original).is_ok()
            {
                p.url = original;
            }

            let clean_name = catchyall_core::engine::sanitize_filename(&suggested_filename);
            let dest_dir =
                catchyall_core::config::suggest_dest_dir(&clean_name, false, None, &settings);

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

            browser_reply(state, "queued_for_confirmation")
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
        IpcRequest::KeepDespiteChecksum { id } => {
            match state.engine.keep_despite_checksum(id).await {
                Ok(()) => IpcResponse::Ok { message: None },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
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
                    tr!(
                        "Master Passphrase updated ({migrated} Vault items re-encrypted)",
                        "Master Passphrase aggiornata ({migrated} elementi Vault ri-cifrati)"
                    )
                } else {
                    t(
                        "Master Passphrase updated",
                        "Master Passphrase aggiornata con successo",
                    )
                    .into()
                }),
            },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::ResetMasterPassphrase {
            current_passphrase,
            unlock_existing_vault,
        } => {
            match state
                .engine
                .reset_master_passphrase(current_passphrase, unlock_existing_vault)
                .await
            {
                Ok(unlocked) => {
                    IpcResponse::Ok {
                        message: Some(if unlocked > 0 {
                            tr!(
                                "Master Passphrase deleted ({unlocked} Vault items restored)",
                                "Master Passphrase eliminata ({unlocked} elementi Vault ripristinati)"
                            )
                        } else {
                            t("Master Passphrase deleted: you can set a new one whenever you like", "Master Passphrase eliminata: puoi impostarne una nuova quando vuoi").into()
                        }),
                    }
                }
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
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
            IpcResponse::Ok {
                message: Some(
                    t(
                        "Vault closed: its files need the passphrase again",
                        "Vault chiuso: per aprire i suoi file serve di nuovo la passphrase",
                    )
                    .into(),
                ),
            }
        }
        IpcRequest::CheckFolders { dirs } => IpcResponse::Folders {
            states: state.engine.check_folders(dirs).await,
        },
        IpcRequest::ScreenLocked => {
            state.engine.screen_locked().await;
            IpcResponse::Ok { message: None }
        }
        IpcRequest::ListFollows => match state.engine.list_follows() {
            Ok(items) => IpcResponse::Follows { items },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::AddFollow { follow } => {
            unit_reply(state.engine.add_follow(follow).await.map(|_| ()))
        }
        IpcRequest::UpdateFollow {
            id,
            interval_minutes,
            auto_download,
            paused,
        } => unit_reply(
            state
                .engine
                .update_follow(id, interval_minutes, auto_download, paused),
        ),
        IpcRequest::RemoveFollow { id } => unit_reply(state.engine.remove_follow(id)),
        IpcRequest::Watch { id } => match state.engine.watch(id).await {
            Ok(url) => IpcResponse::Ok { message: Some(url) },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::CheckFollow { id } => unit_reply(state.engine.check_follow_now(id)),
        IpcRequest::OpenInGui { action } => {
            if state.gui_count.load(Ordering::SeqCst) > 0 {
                state
                    .engine
                    .emit_event(DaemonEvent::GuiActionRequested { action });
            } else {
                let mut pending = state.pending_actions.lock().await;
                if pending.len() < MAX_PENDING_CONFIRMATIONS {
                    pending.push(action);
                }
            }
            browser_reply(state, "sent")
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
        IpcRequest::LocateVaultItem { id, file } => {
            match state.engine.locate_vault_item(id, &file).await {
                Ok(1) => IpcResponse::Ok {
                    message: Some(t("Vault file found", "File del Vault trovato").into()),
                },
                Ok(n) => IpcResponse::Ok {
                    message: Some(tr!("{n} Vault files found", "{n} file del Vault trovati")),
                },
                Err(e) => IpcResponse::Error {
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::DeleteVaultItem { id } => match state.engine.delete_vault_item(id).await {
            Ok(()) => IpcResponse::Ok { message: None },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        IpcRequest::Shutdown => {
            state.shutdown_notify.notify_one();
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
    if catchyall_core::names::is_placeholder(title.trim()) {
        return true;
    }
    let t = title.trim().to_ascii_lowercase();
    // `_tpl_.av1.mp4`: only the beginning counts
    let t = match t.split_once('.') {
        Some((start, _)) if !start.contains(' ') => start.to_string(),
        _ => t,
    };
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
            | "tpl"
            | "_tpl_"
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

#[cfg(test)]
mod tests {
    use super::news_text;

    #[test]
    fn technical_names_are_not_titles() {
        for name in [
            "_TPL_.av1.mp4 2026-12-23 17:12",
            "master",
            "index-v1-a1",
            "",
        ] {
            assert!(super::is_generic_media_title(name), "{name}");
        }
        for name in ["A nice video", "A video. Part 2", "Interview"] {
            assert!(!super::is_generic_media_title(name), "{name}");
        }
    }

    #[test]
    fn notifications_respect_privacy() {
        let titles: Vec<String> = (1..=5).map(|i| format!("Video {i}")).collect();
        let (summary, body) = news_text("Channel", &titles, true, false);
        assert_eq!(summary, "Channel: 5 new items");
        assert!(body.contains("Video 3") && !body.contains("Video 4"));
        let (summary, body) = news_text("Channel", &titles[..1], false, true);
        assert!(!summary.contains("Channel") && !body.contains("Video"));
    }
}
