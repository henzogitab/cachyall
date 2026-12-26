use crate::ipc_client::{ensure_daemon_running, send_request};
use anyhow::{Result, anyhow};
use catchyall_core::{
    AddDownloadParams, AppPaths, DownloadHeaders, DownloadKind, IpcRequest, IpcResponse, MediaMode,
    MediaOptions,
};
use serde_json::{Value, json};
use std::io::{BufRead, Write};
use std::path::PathBuf;
use uuid::Uuid;

const PROTOCOL_VERSION: &str = "2024-11-05";

pub fn run_mcp_server() -> Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let paths = AppPaths::discover();

    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err_resp = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                });
                writeln!(stdout, "{err_resp}")?;
                stdout.flush()?;
                continue;
            }
        };

        let id = req.get("id").cloned();
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        // Notifications (no id) do not receive a JSON-RPC response
        if id.is_none() || method.starts_with("notifications/") {
            continue;
        }
        let id = id.unwrap();

        let response = match method {
            "initialize" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {
                        "tools": {}
                    },
                    "serverInfo": {
                        "name": "catchyall",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            }),
            "ping" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": tool_definitions()
                }
            }),
            "tools/call" => {
                let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let tool_args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                match rt.block_on(execute_tool(&paths, tool_name, &tool_args)) {
                    Ok(text_out) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": text_out }],
                            "isError": false
                        }
                    }),
                    Err(e) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": format!("Error: {e}") }],
                            "isError": true
                        }
                    }),
                }
            }
            other => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("Method not found: {other}") }
            }),
        };

        writeln!(stdout, "{response}")?;
        stdout.flush()?;
    }

    Ok(())
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "list_downloads",
            "description": "List all active, queued, paused, or errored downloads in CatchyAll with progress, speed, and ETA.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "add_download",
            "description": "Add a direct HTTP/HTTPS file download or a yt-dlp media download (video, audio-only, or video with subtitles) to CatchyAll.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "url": { "type": "string", "description": "Direct file URL or video/media URL (YouTube, HLS, etc.)" },
                    "filename": { "type": "string", "description": "Optional custom output filename" },
                    "dest_dir": { "type": "string", "description": "Optional destination folder (defaults to Catch-All / category folder)" },
                    "paused": { "type": "boolean", "description": "If true, add in paused state instead of starting immediately" },
                    "checksum": { "type": "string", "description": "Optional SHA256 or MD5 checksum to verify after download" },
                    "mode": {
                        "type": "string",
                        "enum": ["video_audio", "audio_only", "video_subtitles_separate", "video_subtitles_burned", "subtitles_only"],
                        "description": "Media download mode (for video/audio URLs)"
                    },
                    "max_height": { "type": "integer", "description": "Max video height in pixels (e.g. 2160, 1080, 720)" },
                    "format": { "type": "string", "description": "Container/audio format (mp4, mkv, webm, mp3, opus, m4a, flac)" },
                    "sub_lang": { "type": "string", "description": "Subtitle language selector (e.g. 'it.*,en.*', 'it.*', 'en.*', 'all')" },
                    "sponsorblock": { "type": "boolean", "description": "Remove YouTube sponsor segments via SponsorBlock" },
                    "clip_range": { "type": "string", "description": "Optional clip time range (e.g. '01:30-03:45')" }
                },
                "required": ["url"]
            }
        },
        {
            "name": "grab_links",
            "description": "Analyze one or more URLs (including YouTube playlists) without starting downloads, returning detected filenames, sizes, and durations.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "urls": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "List of URLs to analyze"
                    }
                },
                "required": ["urls"]
            }
        },
        {
            "name": "pause_download",
            "description": "Pause a specific download by UUID.",
            "inputSchema": {
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }
        },
        {
            "name": "resume_download",
            "description": "Resume a paused or errored download by UUID.",
            "inputSchema": {
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }
        },
        {
            "name": "cancel_download",
            "description": "Cancel and remove a download by UUID (deletes .part file and SQLite record).",
            "inputSchema": {
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }
        },
        {
            "name": "pause_all",
            "description": "Pause all active and queued downloads.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "resume_all",
            "description": "Resume all paused downloads.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "set_speed_limit",
            "description": "Set global download speed limit in MB/s (pass 0 for unlimited).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "mb_per_sec": { "type": "number", "description": "Speed cap in MB/s (0 = unlimited)" }
                },
                "required": ["mb_per_sec"]
            }
        }
    ])
}

async fn execute_tool(paths: &AppPaths, name: &str, args: &Value) -> Result<String> {
    match name {
        "list_downloads" => {
            if !paths.socket_path.exists() {
                return Ok("catchyalld is not running (0 active downloads).".into());
            }
            match send_request(&paths.socket_path, &IpcRequest::GetState).await {
                Ok(IpcResponse::State { downloads, .. }) => {
                    Ok(serde_json::to_string_pretty(&downloads)?)
                }
                Ok(IpcResponse::Error { message }) => Err(anyhow!(message)),
                Err(_) => Ok("catchyalld is not running (0 active downloads).".into()),
                _ => Ok("[]".into()),
            }
        }
        "add_download" => {
            ensure_daemon_running(paths)?;
            let url = args
                .get("url")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("Missing required parameter 'url'"))?
                .to_string();
            validate_mcp_public_url(&url).await?;

            let filename = args
                .get("filename")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            if let Some(ref f) = filename {
                let clean = catchyall_core::engine::sanitize_filename(f);
                let lower = clean.to_ascii_lowercase();
                if clean.starts_with('.') || lower.ends_with(".desktop") {
                    return Err(anyhow!(
                        "Security: MCP cannot write hidden dotfiles or .desktop launchers"
                    ));
                }
            }
            let requested_dest = args
                .get("dest_dir")
                .and_then(|v| v.as_str())
                .map(PathBuf::from);
            let dest_dir = if let Some(req_dir) = requested_dest {
                let settings = match send_request(&paths.socket_path, &IpcRequest::GetState).await?
                {
                    IpcResponse::State { settings, .. } => settings,
                    _ => {
                        return Err(anyhow!(
                            "Unable to read CatchyAll settings for path validation"
                        ));
                    }
                };
                Some(validate_mcp_dest_dir(&req_dir, &settings)?)
            } else {
                None
            };
            let paused = args
                .get("paused")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let checksum = args
                .get("checksum")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());

            let explicit_mode = args.get("mode").and_then(|v| v.as_str());
            let is_media = explicit_mode.is_some() || catchyall_core::ytdlp::is_media_url(&url);

            let media_options = if is_media {
                let mode = match explicit_mode {
                    Some("audio_only") => MediaMode::AudioOnly,
                    Some("video_subtitles_separate") => MediaMode::VideoSubtitlesSeparate,
                    Some("video_subtitles_burned") => MediaMode::VideoSubtitlesBurned,
                    Some("subtitles_only") => MediaMode::SubtitlesOnly,
                    _ => MediaMode::VideoAudio,
                };
                let default_fmt = if mode == MediaMode::AudioOnly {
                    "mp3"
                } else {
                    "mp4"
                };
                let format = args
                    .get("format")
                    .and_then(|v| v.as_str())
                    .unwrap_or(default_fmt)
                    .to_string();
                let max_height = args
                    .get("max_height")
                    .and_then(|v| v.as_u64())
                    .map(|v| v as u32);
                let sub_lang = args
                    .get("sub_lang")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let sponsorblock_remove = args
                    .get("sponsorblock")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let clip_range = args
                    .get("clip_range")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());

                Some(MediaOptions {
                    mode,
                    max_height,
                    format,
                    sub_lang,
                    embed_metadata: true,
                    sponsorblock_remove,
                    clip_range,
                    prefix_upload_date: args
                        .get("prefix_upload_date")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                    originals_only: false,
                })
            } else {
                None
            };

            let params = AddDownloadParams {
                url,
                filename,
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
                media_options,
                expected_checksum: checksum,
                file_password: None,
                privacy: None,
            };

            match send_request(&paths.socket_path, &IpcRequest::AddDownload { params }).await? {
                IpcResponse::Added { id } => Ok(json!({ "ok": true, "id": id }).to_string()),
                IpcResponse::Error { message } => Err(anyhow!(message)),
                _ => Ok(json!({ "ok": true }).to_string()),
            }
        }
        "grab_links" => {
            ensure_daemon_running(paths)?;
            let urls: Vec<String> = args
                .get("urls")
                .and_then(|v| v.as_array())
                .ok_or_else(|| anyhow!("Missing 'urls' array"))?
                .iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect();
            for u in &urls {
                validate_mcp_public_url(u).await?;
            }
            match send_request(
                &paths.socket_path,
                &IpcRequest::GrabLinks {
                    urls,
                    headers: DownloadHeaders::default(),
                },
            )
            .await?
            {
                IpcResponse::Grabbed { items } => Ok(serde_json::to_string_pretty(&items)?),
                IpcResponse::Error { message } => Err(anyhow!(message)),
                _ => Ok("[]".into()),
            }
        }
        "pause_download" => {
            let id = parse_uuid(args)?;
            simple_ipc(paths, IpcRequest::Pause { id }).await
        }
        "resume_download" => {
            let id = parse_uuid(args)?;
            simple_ipc(paths, IpcRequest::Resume { id }).await
        }
        "cancel_download" => {
            let id = parse_uuid(args)?;
            simple_ipc(paths, IpcRequest::Cancel { id }).await
        }
        "pause_all" => simple_ipc(paths, IpcRequest::PauseAll).await,
        "resume_all" => simple_ipc(paths, IpcRequest::ResumeAll).await,
        "set_speed_limit" => {
            ensure_daemon_running(paths)?;
            let mb = args
                .get("mb_per_sec")
                .and_then(|v| v.as_f64())
                .ok_or_else(|| anyhow!("Missing 'mb_per_sec' number"))?;
            let bps = if mb <= 0.0 {
                None
            } else {
                Some((mb * 1_000_000.0) as u64)
            };
            match send_request(&paths.socket_path, &IpcRequest::GetState).await? {
                IpcResponse::State { mut settings, .. } => {
                    settings.speed_limit_bps = bps;
                    simple_ipc(paths, IpcRequest::UpdateSettings { settings }).await
                }
                IpcResponse::Error { message } => Err(anyhow!(message)),
                _ => Err(anyhow!("Unexpected response from catchyalld")),
            }
        }
        other => Err(anyhow!("Unknown tool: {other}")),
    }
}

fn is_non_public_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            let oct = v4.octets();
            let is_cgnat = oct[0] == 100 && (oct[1] & 0xc0) == 64; // 100.64.0.0/10
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || is_cgnat
        }
        std::net::IpAddr::V6(v6) => {
            if let Some(mapped_v4) = v6.to_ipv4_mapped() {
                return is_non_public_ip(std::net::IpAddr::V4(mapped_v4));
            }
            let segs = v6.segments();
            // NAT64 well-known prefix 64:ff9b::/96 -> extract embedded IPv4 from last 32 bits
            if segs[0] == 0x0064 && segs[1] == 0xff9b {
                let embedded = std::net::Ipv4Addr::new(
                    (segs[6] >> 8) as u8,
                    (segs[6] & 0xff) as u8,
                    (segs[7] >> 8) as u8,
                    (segs[7] & 0xff) as u8,
                );
                if is_non_public_ip(std::net::IpAddr::V4(embedded)) {
                    return true;
                }
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (segs[0] & 0xfe00) == 0xfc00 // ULA fc00::/7
                || (segs[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
        }
    }
}

/// Blocks SSRF from MCP agents toward localhost, loopback, IPv4-mapped IPv6, CGNAT,
/// link-local, and private LAN hosts (including DNS resolution checks).
async fn validate_mcp_public_url(raw: &str) -> Result<()> {
    let parsed = catchyall_core::config::validate_http_url(raw)?;
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow!("URL missing host"))?
        .to_ascii_lowercase();
    let bare = host.trim_start_matches('[').trim_end_matches(']');

    if bare == "localhost"
        || bare.ends_with(".localhost")
        || bare.ends_with(".local")
        || bare == "0.0.0.0"
    {
        return Err(anyhow!(
            "Security: MCP cannot access localhost or local network host '{bare}'"
        ));
    }

    if let Ok(ip) = bare.parse::<std::net::IpAddr>() {
        if is_non_public_ip(ip) {
            return Err(anyhow!(
                "Security: MCP cannot access private/loopback IP '{ip}'"
            ));
        }
        return Ok(());
    }

    // Resolve DNS hostname and verify every returned IP is public (blocks e.g. 127.0.0.1.nip.io).
    // Fail-closed if DNS resolution fails so unresolvable/local aliases cannot bypass the check.
    let port = parsed.port_or_known_default().unwrap_or(80);
    let addrs = tokio::net::lookup_host((bare, port))
        .await
        .map_err(|e| anyhow!("Security: MCP failed to resolve hostname '{bare}': {e}"))?;
    let mut saw_any = false;
    for sock_addr in addrs {
        saw_any = true;
        if is_non_public_ip(sock_addr.ip()) {
            return Err(anyhow!(
                "Security: MCP hostname '{bare}' resolves to private/loopback IP '{}'",
                sock_addr.ip()
            ));
        }
    }
    if !saw_any {
        return Err(anyhow!(
            "Security: MCP hostname '{bare}' resolved to no addresses"
        ));
    }
    Ok(())
}

/// Ensures MCP `dest_dir` stays strictly within CatchyAll's configured download directories
/// (default download dir or any configured category folder), preventing arbitrary file writes
/// such as `~/.config/autostart/*.desktop` via prompt injection.
fn validate_mcp_dest_dir(
    requested: &std::path::Path,
    settings: &catchyall_core::Settings,
) -> Result<PathBuf> {
    use std::path::Component;

    for comp in requested.components() {
        if matches!(comp, Component::ParentDir) {
            return Err(anyhow!("Security: '..' is not allowed in MCP dest_dir"));
        }
    }

    let mut existing = requested.to_path_buf();
    let mut suffix_parts = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        suffix_parts.push(name.to_os_string());
        match existing.parent() {
            Some(p) if !p.as_os_str().is_empty() => existing = p.to_path_buf(),
            _ => break,
        }
    }
    let mut resolved = std::fs::canonicalize(&existing)
        .map_err(|_| anyhow!("Security: MCP dest_dir base does not exist"))?;
    for part in suffix_parts.into_iter().rev() {
        resolved.push(part);
    }

    let mut allowed_roots: Vec<PathBuf> = Vec::new();
    if let Ok(c) = std::fs::canonicalize(&settings.default_download_dir) {
        allowed_roots.push(c);
    }
    for cat in &settings.categories {
        if let Some(d) = &cat.dest_dir
            && let Ok(c) = std::fs::canonicalize(d)
        {
            allowed_roots.push(c);
        }
    }

    if allowed_roots.iter().any(|root| resolved.starts_with(root)) {
        Ok(resolved)
    } else {
        Err(anyhow!(
            "Security: MCP dest_dir '{}' is outside configured CatchyAll download directories",
            requested.display()
        ))
    }
}

fn parse_uuid(args: &Value) -> Result<Uuid> {
    let raw = args
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Missing 'id' UUID"))?;
    Uuid::parse_str(raw).map_err(|e| anyhow!("Invalid UUID '{raw}': {e}"))
}

async fn simple_ipc(paths: &AppPaths, req: IpcRequest) -> Result<String> {
    ensure_daemon_running(paths)?;
    match send_request(&paths.socket_path, &req).await? {
        IpcResponse::Error { message } => Err(anyhow!(message)),
        _ => Ok(json!({ "ok": true }).to_string()),
    }
}
