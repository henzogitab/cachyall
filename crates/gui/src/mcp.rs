use crate::ipc_client::{ensure_daemon_running, send_request};
use anyhow::{Result, anyhow};
use cachyall_core::{
    AddDownloadParams, AppPaths, DownloadHeaders, DownloadKind, IpcRequest, IpcResponse,
    MediaMode, MediaOptions,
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
                        "name": "cachyall",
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
                let tool_args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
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
            "description": "List all active, queued, paused, or errored downloads in CachyAll with progress, speed, and ETA.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "add_download",
            "description": "Add a direct HTTP/HTTPS file download or a yt-dlp media download (video, audio-only, or video with subtitles) to CachyAll.",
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
                return Ok("cachyalld is not running (0 active downloads).".into());
            }
            match send_request(&paths.socket_path, &IpcRequest::GetState).await {
                Ok(IpcResponse::State { downloads, .. }) => {
                    Ok(serde_json::to_string_pretty(&downloads)?)
                }
                Ok(IpcResponse::Error { message }) => Err(anyhow!(message)),
                Err(_) => Ok("cachyalld is not running (0 active downloads).".into()),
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

            let filename = args
                .get("filename")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let dest_dir = args
                .get("dest_dir")
                .and_then(|v| v.as_str())
                .map(PathBuf::from);
            let paused = args.get("paused").and_then(|v| v.as_bool()).unwrap_or(false);
            let checksum = args
                .get("checksum")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());

            let explicit_mode = args.get("mode").and_then(|v| v.as_str());
            let is_media = explicit_mode.is_some() || cachyall_core::ytdlp::is_media_url(&url);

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
                _ => Err(anyhow!("Unexpected response from cachyalld")),
            }
        }
        other => Err(anyhow!("Unknown tool: {other}")),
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
