use crate::config::validate_http_url;
use crate::engine::sanitize_filename;
use crate::i18n::t;
use crate::models::{
    DownloadHeaders, MediaMode, MediaOptions, MediaPlaylistEntry, MediaProbeResult,
};
use crate::sandbox::Sandbox;
use crate::tr;
use anyhow::{Context, Result, anyhow};
use serde_json::Value;
use std::collections::BTreeSet;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;
use uuid::Uuid;

/// The index of a stream (HLS or DASH), whose address says nothing about its content.
pub fn is_stream_url(raw: &str) -> bool {
    let path = raw
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    path.ends_with(".m3u8") || path.ends_with(".mpd")
}

/// Returns true if the URL is a valid http(s) URL pointing to a known media/streaming site
/// or an HLS/DASH manifest that should be handled via `yt-dlp` + `ffmpeg`.
pub fn is_media_url(raw: &str) -> bool {
    let Ok(parsed) = validate_http_url(raw) else {
        return false;
    };
    let path_lower = parsed.path().to_ascii_lowercase();
    if path_lower.ends_with(".m3u8")
        || path_lower.ends_with(".mpd")
        || path_lower.contains(".m3u8/")
        || path_lower.contains(".mpd/")
    {
        return true;
    }

    let Some(host) = parsed.host_str().map(|h| h.to_ascii_lowercase()) else {
        return false;
    };

    const MEDIA_HOSTS: &[&str] = &[
        "youtube.com",
        "youtu.be",
        "music.youtube.com",
        "twitch.tv",
        "clips.twitch.tv",
        "vimeo.com",
        "dailymotion.com",
        "soundcloud.com",
        "bandcamp.com",
        "tiktok.com",
        "instagram.com",
        "facebook.com",
        "fb.watch",
        "x.com",
        "twitter.com",
        "reddit.com",
        "v.redd.it",
        "rumble.com",
        "odysee.com",
        "bilibili.com",
        "peertube",
    ];

    MEDIA_HOSTS
        .iter()
        .any(|h| host == *h || host.ends_with(&format!(".{h}")))
}

pub fn ffmpeg_version() -> Option<String> {
    let out = std::process::Command::new("ffmpeg")
        .arg("-version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let first = String::from_utf8_lossy(&out.stdout)
        .lines()
        .next()?
        .trim()
        .to_string();
    Some(
        first
            .split_whitespace()
            .take(3)
            .collect::<Vec<_>>()
            .join(" "),
    )
}

pub fn ytdlp_version() -> Option<String> {
    let out = std::process::Command::new("yt-dlp")
        .arg("--version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let v = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if v.is_empty() { None } else { Some(v) }
}

pub fn is_ffmpeg_available() -> bool {
    ffmpeg_version().is_some()
}

pub fn is_ytdlp_available() -> bool {
    ytdlp_version().is_some()
}

/// A private 0600 file for cookies and headers: on the command line any user could read them.
struct TempFile {
    path: PathBuf,
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl TempFile {
    fn new(kind: &str, content: &str) -> std::io::Result<Self> {
        let uid = unsafe { libc::geteuid() };
        let dir = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .filter(|p| p.exists())
            .unwrap_or_else(|| PathBuf::from(format!("/run/user/{uid}")));
        let dir = if dir.exists() {
            dir
        } else {
            std::env::temp_dir()
        };
        let path = dir.join(format!("catchyall-{kind}-{}.txt", Uuid::new_v4()));
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)?;
        let temp = Self { path };
        file.write_all(content.as_bytes())?;
        Ok(temp)
    }
}

/// Files read by yt-dlp, removed when it ends.
#[derive(Default)]
struct RequestFiles {
    cookies: Option<TempFile>,
    headers: Option<TempFile>,
}

impl RequestFiles {
    fn readable(&self) -> Vec<PathBuf> {
        self.headers.iter().map(|f| f.path.clone()).collect()
    }

    fn cookies(&self) -> Option<&Path> {
        self.cookies.as_ref().map(|f| f.path.as_path())
    }
}

fn cookie_file(url: &str, cookie_header: &str) -> Option<TempFile> {
    let parsed = validate_http_url(url).ok()?;
    let host = parsed.host_str()?;
    let secure = if parsed.scheme() == "https" {
        "TRUE"
    } else {
        "FALSE"
    };
    let mut content = String::from("# Netscape HTTP Cookie File\n");
    for pair in cookie_header.split(';') {
        if let Some((name, value)) = pair.trim().split_once('=') {
            let (name, value) = (name.trim(), value.trim());
            if !name.is_empty()
                && !name.contains(['\t', '\n', '\r'])
                && !value.contains(['\t', '\n', '\r'])
            {
                content += &format!(".{host}\tTRUE\t/\t{secure}\t0\t{name}\t{value}\n");
            }
        }
    }
    TempFile::new("cookies", &content).ok()
}

/// Options for yt-dlp, quoted as in a shell.
fn header_file(headers: &DownloadHeaders) -> Option<TempFile> {
    if headers.extra.is_empty() {
        return None;
    }
    let content: String = headers
        .extra
        .iter()
        .map(|(name, value)| {
            let value = value.replace('\'', r#"'"'"'"#);
            format!("--add-headers '{name}:{value}'\n")
        })
        .collect();
    TempFile::new("headers", &content).ok()
}

fn apply_ytdlp_headers(cmd: &mut Command, url: &str, headers: &DownloadHeaders) -> RequestFiles {
    let mut files = RequestFiles::default();
    if let Some(ua) = headers
        .user_agent
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        cmd.arg("--user-agent").arg(ua);
    }
    if let Some(referer) = headers.referer.as_deref().filter(|s| !s.trim().is_empty()) {
        cmd.arg("--referer").arg(referer);
    }
    if let Some(cookie) = headers.cookie.as_deref().filter(|s| !s.trim().is_empty()) {
        files.cookies = cookie_file(url, cookie);
    }
    if let Some(cookies) = &files.cookies {
        cmd.arg("--cookies").arg(&cookies.path);
    }
    files.headers = header_file(headers);
    if let Some(file) = &files.headers {
        cmd.arg("--config-locations").arg(&file.path);
    }
    files
}

/// Did the site answer "forbidden"? Of a stream only the pieces may be refused.
fn is_refused(error: &str) -> bool {
    error.contains("403")
        || error.contains("fragment 1 not found")
        || error.contains("downloaded file is empty")
}

/// Can yt-dlp open connections like a real browser? Some sites refuse all the others.
async fn can_impersonate() -> bool {
    let mut cmd = Command::new("yt-dlp");
    cmd.arg("--list-impersonate-targets")
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    cmd.output().await.is_ok_and(|out| {
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .any(|l| l.starts_with("Chrome") && !l.contains("unavailable"))
    })
}

fn refused_message(error: &str, can_impersonate: bool) -> anyhow::Error {
    let hint = if can_impersonate {
        t(
            "Reload the page, start the video and send it again: its address may have expired",
            "Ricarica la pagina, avvia il video e invialo di nuovo: il suo indirizzo potrebbe essere scaduto",
        )
    } else {
        t(
            "Reload the page, start the video and send it again. If it is not enough: sudo pacman -S python-curl_cffi",
            "Ricarica la pagina, avvia il video e invialo di nuovo. Se non basta: sudo pacman -S python-curl_cffi",
        )
    };
    anyhow!(tr!(
        "The site refused the download. {hint} ({error})",
        "Il sito ha rifiutato il download. {hint} ({error})"
    ))
}

/// How yt-dlp reaches the network, and where it can keep its own files.
pub struct MediaContext {
    pub proxy_url: Option<String>,
    pub cookies_browser: Option<String>,
    pub source_address: Option<std::net::IpAddr>,
    pub cache_dir: PathBuf,
}

impl MediaContext {
    pub(crate) fn cookies_browser(&self) -> Option<&str> {
        self.cookies_browser
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Options shared by every use of yt-dlp.
    pub(crate) fn apply(&self, cmd: &mut Command) {
        if let Some(browser) = self.cookies_browser() {
            cmd.arg("--cookies-from-browser").arg(browser);
        }
        if let Some(proxy) = self.proxy_url.as_deref().filter(|s| !s.trim().is_empty()) {
            cmd.arg("--proxy").arg(proxy);
        }
        if let Some(address) = self.source_address {
            cmd.arg("--source-address").arg(address.to_string());
        }
    }

    fn confine(
        &self,
        cmd: &mut Command,
        work_dir: Option<&Path>,
        files: &RequestFiles,
    ) -> Result<()> {
        Sandbox {
            cache_dir: &self.cache_dir,
            work_dir,
            file: files.cookies(),
            readable: &files.readable(),
            writable: &[],
            cookies_browser: self.cookies_browser(),
        }
        .apply(cmd)
    }
}

/// Runs yt-dlp in listing mode and returns its JSON.
async fn dump_json(
    url: &str,
    headers: &DownloadHeaders,
    context: &MediaContext,
    max_entries: Option<usize>,
) -> Result<Value> {
    match dump_json_once(url, headers, context, max_entries, false).await {
        Err(e) if is_refused(&e.to_string()) => {
            if !can_impersonate().await {
                return Err(refused_message(&e.to_string(), false));
            }
            dump_json_once(url, headers, context, max_entries, true).await
        }
        result => result,
    }
}

async fn dump_json_once(
    url: &str,
    headers: &DownloadHeaders,
    context: &MediaContext,
    max_entries: Option<usize>,
    impersonate: bool,
) -> Result<Value> {
    validate_http_url(url)?;
    if !is_ytdlp_available() {
        return Err(anyhow!(t(
            "yt-dlp is not installed. Install it on CachyOS with: sudo pacman -S yt-dlp",
            "yt-dlp non installato. Installalo su CachyOS con: sudo pacman -S yt-dlp"
        )));
    }

    let mut cmd = Command::new("yt-dlp");
    cmd.arg("--dump-single-json")
        .arg("--flat-playlist")
        .arg("--no-warnings")
        .arg("--skip-download");
    if let Some(max) = max_entries {
        cmd.arg("--playlist-end").arg(max.to_string());
    }
    let files = apply_ytdlp_headers(&mut cmd, url, headers);
    if impersonate {
        cmd.arg("--impersonate").arg("chrome");
    }
    context.apply(&mut cmd);
    context.confine(&mut cmd, None, &files)?;
    cmd.arg("--")
        .arg(url)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let output = cmd
        .output()
        .await
        .context("Failed to execute yt-dlp for probing")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let msg = stderr
            .lines()
            .last()
            .unwrap_or(t("yt-dlp probe failed", "analisi con yt-dlp fallita"));
        return Err(anyhow!("yt-dlp: {msg}"));
    }
    serde_json::from_slice(&output.stdout).context(t(
        "Invalid JSON output from yt-dlp",
        "Risposta di yt-dlp non valida",
    ))
}

pub struct FeedEntry {
    /// Stable identifier within the site.
    pub key: String,
    pub url: String,
    pub title: String,
    /// False for announced, live or private entries.
    pub available: bool,
}

pub struct Feed {
    pub title: String,
    pub entries: Vec<FeedEntry>,
}

fn collect_feed_entries(list: &Value, out: &mut Vec<FeedEntry>) {
    for item in list
        .get("entries")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if item.get("entries").is_some() {
            collect_feed_entries(item, out);
            continue;
        }
        let text = |name: &str| item.get(name).and_then(Value::as_str);
        let Some(url) = text("webpage_url")
            .or_else(|| text("url"))
            .filter(|u| validate_http_url(u).is_ok())
        else {
            continue;
        };
        let title = text("title").unwrap_or("video");
        out.push(FeedEntry {
            key: text("id").unwrap_or(url).to_string(),
            url: url.to_string(),
            title: title.to_string(),
            available: !matches!(text("live_status"), Some("is_upcoming" | "is_live"))
                && !matches!(title, "[Private video]" | "[Deleted video]"),
        });
    }
}

/// Lists the entries of a channel or playlist.
pub async fn list_feed(
    url: &str,
    context: &MediaContext,
    max_entries: Option<usize>,
) -> Result<Feed> {
    let val = dump_json(url, &DownloadHeaders::default(), context, max_entries).await?;
    let mut entries = Vec::new();
    collect_feed_entries(&val, &mut entries);
    let title = ["channel", "uploader", "title"]
        .iter()
        .filter_map(|n| val.get(*n).and_then(Value::as_str))
        .find(|t| !t.trim().is_empty())
        .unwrap_or(t("Channel", "Canale"))
        .to_string();
    // For a playlist its own name says more than the one of its author
    let title = match val.get("title").and_then(Value::as_str) {
        Some(t) if max_entries.is_none() && !t.trim().is_empty() => t.to_string(),
        _ => title,
    };
    Ok(Feed { title, entries })
}

pub async fn probe_media(
    url: &str,
    headers: &DownloadHeaders,
    context: &MediaContext,
) -> Result<MediaProbeResult> {
    let val = dump_json(url, headers, context, None).await?;

    let is_playlist = val.get("_type").and_then(|v| v.as_str()) == Some("playlist")
        && val
            .get("entries")
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty());

    let title = val
        .get("title")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| "video".into());

    let uploader = val
        .get("uploader")
        .or_else(|| val.get("channel"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let duration_secs = val
        .get("duration")
        .and_then(|v| v.as_f64())
        .map(|d| d.max(0.0) as u64);

    let mut entries = Vec::new();
    if is_playlist && let Some(arr) = val.get("entries").and_then(|v| v.as_array()) {
        for item in arr {
            let entry_url = item
                .get("webpage_url")
                .or_else(|| item.get("url"))
                .and_then(|v| v.as_str())
                .map(|u| {
                    if u.starts_with("http") {
                        u.to_string()
                    } else if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
                        format!("https://www.youtube.com/watch?v={id}")
                    } else {
                        u.to_string()
                    }
                });
            if let Some(e_url) = entry_url {
                let e_title = item
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("video")
                    .to_string();
                let e_dur = item
                    .get("duration")
                    .and_then(|v| v.as_f64())
                    .map(|d| d.max(0.0) as u64);
                entries.push(MediaPlaylistEntry {
                    url: e_url,
                    title: e_title,
                    duration_secs: e_dur,
                });
            }
        }
    }

    let mut heights = BTreeSet::new();
    if let Some(formats) = val.get("formats").and_then(|v| v.as_array()) {
        for f in formats {
            let vcodec = f.get("vcodec").and_then(|v| v.as_str()).unwrap_or("none");
            if vcodec != "none"
                && let Some(h) = f.get("height").and_then(|v| v.as_u64())
                && h >= 144
            {
                heights.insert(h as u32);
            }
        }
    }
    let available_heights: Vec<u32> = heights.into_iter().rev().collect();

    Ok(MediaProbeResult {
        url: url.to_string(),
        title,
        uploader,
        duration_secs,
        is_playlist,
        entries,
        available_heights,
    })
}

pub struct MediaDownloadProgress<'a> {
    pub downloaded: &'a AtomicU64,
    pub total: &'a AtomicU64,
    pub speed_bps: &'a AtomicU64,
    pub cancel_flag: &'a AtomicBool,
    pub cancel_rx: &'a mut watch::Receiver<bool>,
}

pub struct MediaDownloadOutput {
    pub main_file: PathBuf,
    pub sidecar_files: Vec<PathBuf>,
}

/// Runs `yt-dlp` inside a dedicated temporary directory under `partials_dir/<id>/`,
/// supports `--continue` resume, `--limit-rate`, separate `.srt` subtitles, and `ffmpeg` burned-in
/// subtitles, returning the completed main file and any sidecar subtitle files.
#[allow(clippy::too_many_arguments)]
pub async fn download_media_to_partial_dir(
    url: &str,
    desired_base_name: &str,
    work_dir: &Path,
    headers: &DownloadHeaders,
    options: &MediaOptions,
    speed_limit_bps: Option<u64>,
    context: &MediaContext,
    mut progress: MediaDownloadProgress<'_>,
) -> Result<Option<MediaDownloadOutput>> {
    let mut download = async |impersonate| {
        download_media_once(
            url,
            desired_base_name,
            work_dir,
            headers,
            options,
            speed_limit_bps,
            context,
            &mut progress,
            impersonate,
        )
        .await
    };
    let error = match download(false).await {
        Err(e) if is_refused(&e.to_string()) => e.to_string(),
        result => return result,
    };
    if !can_impersonate().await {
        return Err(refused_message(&error, false));
    }
    match download(true).await {
        Err(e) if is_refused(&e.to_string()) => Err(refused_message(&e.to_string(), true)),
        result => result,
    }
}

#[allow(clippy::too_many_arguments)]
async fn download_media_once(
    url: &str,
    desired_base_name: &str,
    work_dir: &Path,
    headers: &DownloadHeaders,
    options: &MediaOptions,
    speed_limit_bps: Option<u64>,
    context: &MediaContext,
    progress: &mut MediaDownloadProgress<'_>,
    impersonate: bool,
) -> Result<Option<MediaDownloadOutput>> {
    validate_http_url(url)?;
    if !is_ytdlp_available() {
        return Err(anyhow!(t(
            "yt-dlp is not installed. Install it on CachyOS with: sudo pacman -S yt-dlp",
            "yt-dlp non installato. Installalo su CachyOS con: sudo pacman -S yt-dlp"
        )));
    }

    tokio::fs::create_dir_all(work_dir).await?;

    // In a template `%` has a meaning of its own
    let clean_stem = strip_known_ext(&sanitize_filename(desired_base_name)).replace('%', "%%");
    let output_template = if options.prefix_upload_date {
        format!(
            "./%(upload_date>%Y-%m-%d,release_date>%Y-%m-%d|0000-00-00)s - {clean_stem}.%(ext)s"
        )
    } else {
        format!("./{clean_stem}.%(ext)s")
    };

    let mut cmd = Command::new("yt-dlp");
    // Relative output from inside `work_dir`: if an encrypted mount is locked meanwhile, yt-dlp and
    // the ffmpeg it starts can never write to the plain folder that appears in its place.
    cmd.current_dir(work_dir)
        .arg("--no-playlist")
        .arg("--continue")
        .arg("--newline")
        .arg("--no-warnings")
        .arg("--progress-template")
        .arg("download:CATCHYALL|%(progress.downloaded_bytes)s|%(progress.total_bytes)s|%(progress.total_bytes_estimate)s|%(progress.speed)s")
        .arg("-o")
        .arg(&output_template);

    let files = apply_ytdlp_headers(&mut cmd, url, headers);
    if impersonate {
        cmd.arg("--impersonate").arg("chrome");
    }
    context.apply(&mut cmd);
    context.confine(&mut cmd, Some(work_dir), &files)?;

    if let Some(limit) = speed_limit_bps.filter(|&v| v > 0) {
        cmd.arg("--limit-rate").arg(limit.to_string());
    }

    if options.embed_metadata {
        cmd.arg("--embed-metadata").arg("--embed-chapters");
        let fmt_lower = options.format.trim().to_ascii_lowercase();
        if matches!(
            fmt_lower.as_str(),
            "mp4" | "mkv" | "mp3" | "m4a" | "flac" | "opus" | ""
        ) {
            cmd.arg("--embed-thumbnail");
        }
    }

    if options.sponsorblock_remove {
        cmd.arg("--sponsorblock-remove").arg("default");
    }

    if let Some(range) = options
        .clip_range
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let section = if range.starts_with('*') {
            range.to_string()
        } else {
            format!("*{range}")
        };
        cmd.arg("--download-sections")
            .arg(section)
            .arg("--force-keyframes-at-cuts");
    }

    match options.mode {
        MediaMode::Gallery => return Err(anyhow!("yt-dlp does not download galleries")),
        MediaMode::VideoAudio
        | MediaMode::VideoSubtitlesSeparate
        | MediaMode::VideoSubtitlesBurned => {
            let fmt_selector = match options.max_height {
                Some(h) => format!("bestvideo[height<={h}]+bestaudio/best[height<={h}]/best"),
                None => "bestvideo+bestaudio/best".into(),
            };
            cmd.arg("-f").arg(fmt_selector);
            let container = if options.format.trim().is_empty() {
                "mp4"
            } else {
                options.format.trim()
            };
            cmd.arg("--merge-output-format").arg(container);

            if matches!(
                options.mode,
                MediaMode::VideoSubtitlesSeparate | MediaMode::VideoSubtitlesBurned
            ) {
                let langs = options
                    .sub_lang
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("it.*,en.*");
                cmd.arg("--write-subs")
                    .arg("--write-auto-subs")
                    .arg("--sub-langs")
                    .arg(langs)
                    .arg("--convert-subs")
                    .arg("srt");
            }
        }
        MediaMode::AudioOnly => {
            let audio_fmt = if options.format.trim().is_empty() {
                "mp3"
            } else {
                options.format.trim()
            };
            cmd.arg("-x")
                .arg("--audio-format")
                .arg(audio_fmt)
                .arg("--audio-quality")
                .arg("0");
        }
        MediaMode::SubtitlesOnly => {
            let langs = options
                .sub_lang
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("it.*,en.*");
            cmd.arg("--skip-download")
                .arg("--write-subs")
                .arg("--write-auto-subs")
                .arg("--sub-langs")
                .arg(langs)
                .arg("--convert-subs")
                .arg("srt");
        }
    }

    cmd.arg("--")
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().context("Failed to spawn yt-dlp")?;
    let stdout = child.stdout.take().context("Missing yt-dlp stdout")?;
    let stderr = child.stderr.take().context("Missing yt-dlp stderr")?;

    let stderr_handle = tokio::spawn(async move {
        let mut r = BufReader::new(stderr);
        let mut last_err = String::new();
        let mut line = String::new();
        while let Ok(n) = r.read_line(&mut line).await {
            if n == 0 {
                break;
            }
            let t = line.trim();
            if !t.is_empty() {
                last_err = t.to_string();
            }
            line.clear();
        }
        last_err
    });

    let mut reader = BufReader::new(stdout);
    let mut line = String::new();

    loop {
        line.clear();
        let read_res = tokio::select! {
            _ = progress.cancel_rx.changed() => {
                if progress.cancel_flag.load(Ordering::SeqCst) {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    return Ok(None);
                }
                continue;
            }
            res = reader.read_line(&mut line) => res,
        };

        match read_res {
            Ok(0) => break,
            Ok(_) => {
                if let Some(rest) = line.trim().strip_prefix("CATCHYALL|") {
                    let parts: Vec<&str> = rest.split('|').collect();
                    if parts.len() >= 4 {
                        if let Some(dl) = parse_opt_u64(parts[0]) {
                            progress.downloaded.store(dl, Ordering::Relaxed);
                        }
                        if let Some(tot) =
                            parse_opt_u64(parts[1]).or_else(|| parse_opt_u64(parts[2]))
                        {
                            progress.total.store(tot, Ordering::Relaxed);
                        }
                        if let Some(spd) = parse_opt_u64(parts[3]) {
                            progress.speed_bps.store(spd, Ordering::Relaxed);
                        }
                    }
                }
            }
            Err(_) => break,
        }
    }

    let status = child.wait().await?;
    let last_stderr = stderr_handle.await.unwrap_or_default();

    if progress.cancel_flag.load(Ordering::SeqCst) {
        return Ok(None);
    }

    if !status.success() {
        let msg = if last_stderr.is_empty() {
            tr!(
                "yt-dlp exited with code {:?}",
                "yt-dlp si è fermato con il codice {:?}",
                status.code()
            )
        } else {
            last_stderr
        };
        return Err(anyhow!(msg));
    }

    // Locate the completed output file and any subtitle files inside work_dir
    let mut best_file: Option<(PathBuf, u64)> = None;
    let mut sub_files: Vec<PathBuf> = Vec::new();
    let mut dir = tokio::fs::read_dir(work_dir).await?;
    while let Some(entry) = dir.next_entry().await? {
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.ends_with(".part") || name.ends_with(".ytdl") || name.ends_with(".temp") {
            continue;
        }
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".srt") || lower.ends_with(".vtt") || lower.ends_with(".ass") {
            sub_files.push(p);
            continue;
        }
        let size = entry.metadata().await.map(|m| m.len()).unwrap_or(0);
        if best_file.as_ref().is_none_or(|(_, s)| size >= *s) {
            best_file = Some((p, size));
        }
    }

    if options.mode == MediaMode::SubtitlesOnly {
        if sub_files.is_empty() {
            return Err(anyhow!(t(
                "No subtitles available for this video in the selected language",
                "Nessun sottotitolo disponibile per questo video nella lingua selezionata"
            )));
        }
        let main_file = sub_files.remove(0);
        let size = tokio::fs::metadata(&main_file)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        progress.downloaded.store(size, Ordering::Relaxed);
        progress.total.store(size, Ordering::Relaxed);
        return Ok(Some(MediaDownloadOutput {
            main_file,
            sidecar_files: sub_files,
        }));
    }

    let (mut final_file, mut size) = best_file.ok_or_else(|| {
        anyhow!(t(
            "yt-dlp finished but no output file was found",
            "yt-dlp ha finito, ma il file non c'è"
        ))
    })?;

    let sidecar_files = match options.mode {
        MediaMode::VideoSubtitlesSeparate => sub_files,
        MediaMode::VideoSubtitlesBurned => {
            if let Some(chosen_sub) =
                pick_preferred_subtitle(&sub_files, options.sub_lang.as_deref())
            {
                final_file = burn_subtitles_ffmpeg(
                    context,
                    work_dir,
                    &final_file,
                    &chosen_sub,
                    &options.format,
                )
                .await?;
                size = tokio::fs::metadata(&final_file)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(size);
            }
            Vec::new()
        }
        _ => Vec::new(),
    };

    progress.downloaded.store(size, Ordering::Relaxed);
    progress.total.store(size, Ordering::Relaxed);
    Ok(Some(MediaDownloadOutput {
        main_file: final_file,
        sidecar_files,
    }))
}

fn pick_preferred_subtitle(subs: &[PathBuf], preferred_lang: Option<&str>) -> Option<PathBuf> {
    if subs.is_empty() {
        return None;
    }
    let want_it = preferred_lang
        .map(|s| s.to_ascii_lowercase().contains("it"))
        .unwrap_or(true);

    if want_it
        && let Some(it) = subs.iter().find(|p| {
            let n = p
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            n.contains(".it.") || n.contains(".it-")
        })
    {
        return Some(it.clone());
    }
    if let Some(en) = subs.iter().find(|p| {
        let n = p
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        n.contains(".en.") || n.contains(".en-")
    }) {
        return Some(en.clone());
    }
    subs.first().cloned()
}

/// Hardcodes (burns) an `.srt`/`.vtt`/`.ass` subtitle track directly into the video frames
/// using `ffmpeg` inside `work_dir`, preserving the original filename.
async fn burn_subtitles_ffmpeg(
    context: &MediaContext,
    work_dir: &Path,
    video_path: &Path,
    sub_path: &Path,
    format: &str,
) -> Result<PathBuf> {
    let sub_ext = sub_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("srt");
    let safe_sub_name = format!("catchyall_burn.{sub_ext}");
    let safe_sub_path = work_dir.join(&safe_sub_name);
    tokio::fs::copy(sub_path, &safe_sub_path).await?;

    let video_ext = video_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or(if format.is_empty() { "mp4" } else { format });
    let temp_out_name = format!("catchyall_burned.{video_ext}");
    let temp_out_path = work_dir.join(&temp_out_name);
    let video_file_name = video_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow!("Invalid video filename"))?;

    let mut cmd = Command::new("ffmpeg");
    cmd.current_dir(work_dir)
        .arg("-y")
        .arg("-i")
        .arg(video_file_name)
        .arg("-vf")
        .arg(format!("subtitles={safe_sub_name}"));

    if video_ext.eq_ignore_ascii_case("webm") {
        cmd.arg("-c:v")
            .arg("libvpx-vp9")
            .arg("-crf")
            .arg("30")
            .arg("-b:v")
            .arg("0")
            .arg("-c:a")
            .arg("copy");
    } else {
        cmd.arg("-c:v")
            .arg("libx264")
            .arg("-preset")
            .arg("veryfast")
            .arg("-crf")
            .arg("20")
            .arg("-c:a")
            .arg("copy");
    }

    context.confine(&mut cmd, Some(work_dir), &RequestFiles::default())?;
    cmd.arg(&temp_out_name)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());

    let output = cmd.output().await.context(t(
        "Failed to run ffmpeg for burning subtitles",
        "Impossibile avviare ffmpeg per i sottotitoli",
    ))?;

    let _ = tokio::fs::remove_file(&safe_sub_path).await;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let err_line = stderr.lines().last().unwrap_or(t(
            "ffmpeg subtitle burn-in failed",
            "impossibile stampare i sottotitoli con ffmpeg",
        ));
        return Err(anyhow!("ffmpeg: {err_line}"));
    }

    // Replace original video with burned-in video so the desired filename is preserved
    tokio::fs::rename(&temp_out_path, video_path).await?;
    Ok(video_path.to_path_buf())
}

fn parse_opt_u64(s: &str) -> Option<u64> {
    let t = s.trim();
    if t.is_empty() || t == "NA" || t == "None" {
        return None;
    }
    t.parse::<f64>().ok().map(|v| v.max(0.0) as u64)
}

fn strip_known_ext(name: &str) -> String {
    let p = Path::new(name);
    if let Some(ext) = p.extension().and_then(|e| e.to_str()) {
        let lower = ext.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "mp4" | "mkv" | "webm" | "mp3" | "opus" | "m4a" | "flac" | "m3u8" | "mpd"
        ) && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
            && !stem.trim().is_empty()
        {
            return stem.to_string();
        }
    }
    name.to_string()
}
