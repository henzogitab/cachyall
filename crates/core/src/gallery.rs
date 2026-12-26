//! Whole blogs and image galleries, through the optional program `gallery-dl`. The files go
//! straight into the destination, in a folder for the site and one for the blog: those already
//! there are skipped, so a download can be stopped and resumed at any time.
use crate::config::validate_http_url;
use crate::i18n::t;
use crate::models::MediaOptions;
use crate::sandbox::Sandbox;
use crate::tr;
use crate::ytdlp::{Feed, FeedEntry, MediaContext};
use anyhow::{Context, Result, anyhow};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;

fn missing() -> &'static str {
    t(
        "gallery-dl is not installed. Install it on CachyOS with: sudo pacman -S gallery-dl",
        "gallery-dl non installato. Installalo su CachyOS con: sudo pacman -S gallery-dl",
    )
}
/// The speed is an average over this time: files arrive whole, one by one.
const SPEED_WINDOW: Duration = Duration::from_secs(5);

/// Sites made of image collections. Others also work, choosing the gallery mode by hand.
const HOSTS: &[&str] = &[
    "deviantart.com",
    "artstation.com",
    "flickr.com",
    "pixiv.net",
    "imgur.com",
    "danbooru.donmai.us",
    "furaffinity.net",
    "newgrounds.com",
    "behance.net",
];
/// First part of the addresses of Tumblr that are not blogs.
const TUMBLR_PAGES: &[&str] = &[
    "dashboard",
    "explore",
    "login",
    "logout",
    "register",
    "settings",
    "likes",
    "following",
    "followers",
    "tagged",
    "search",
    "inbox",
    "messages",
    "new",
    "activity",
    "communities",
    "domains",
    "help",
    "about",
    "policy",
    "privacy",
    "apps",
    "download",
    "live",
    "tips",
    "docs",
    "oauth",
];

/// Address of the whole blog or gallery a page belongs to.
pub fn gallery_url(raw: &str) -> Option<String> {
    let url = validate_http_url(raw).ok()?;
    let host = url.host_str()?.to_ascii_lowercase();
    let is = |h: &str| host == h || host.ends_with(&format!(".{h}"));
    let mut path = url.path_segments()?.filter(|s| !s.is_empty());
    if is("tumblr.com") {
        let blog = match host.strip_suffix(".tumblr.com") {
            Some("www") | None => {
                let first = path.next()?.trim_start_matches('@');
                match first {
                    "blog" => path.find(|s| *s != "view")?,
                    _ => first,
                }
            }
            // Servers of the images and other services
            Some(sub) if sub.contains('.') || matches!(sub, "assets" | "static" | "api") => {
                return None;
            }
            Some(sub) => sub,
        };
        let is_name = blog.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
        return (is_name && !TUMBLR_PAGES.contains(&blog))
            .then(|| format!("https://{blog}.tumblr.com/"));
    }
    // A single image is better downloaded as it is
    let is_file = crate::watch::is_playable(url.path())
        || [".jpg", ".jpeg", ".png", ".gif", ".webp"]
            .iter()
            .any(|e| url.path().to_ascii_lowercase().ends_with(e));
    (HOSTS.iter().any(|h| is(h)) && !is_file && path.next().is_some())
        .then(|| raw.trim().to_string())
}

/// Short name of a gallery, for the list of downloads.
pub fn gallery_name(url: &str) -> String {
    let Ok(parsed) = validate_http_url(url) else {
        return "galleria".into();
    };
    let host = parsed.host_str().unwrap_or("galleria");
    let host = host.strip_prefix("www.").unwrap_or(host);
    if let Some(blog) = host.strip_suffix(".tumblr.com") {
        return blog.to_string();
    }
    match parsed
        .path_segments()
        .and_then(|mut s| s.rfind(|p| !p.is_empty()))
    {
        Some(last) => format!("{host} - {last}"),
        None => host.to_string(),
    }
}

pub fn version() -> Option<String> {
    let out = std::process::Command::new("gallery-dl")
        .arg("--version")
        .stdin(Stdio::null())
        .output()
        .ok()
        .filter(|o| o.status.success())?;
    let text = String::from_utf8_lossy(&out.stdout);
    text.lines().next().map(|l| l.trim().to_string())
}

fn is_missing() -> bool {
    let path = std::env::var_os("PATH").unwrap_or_default();
    !std::env::split_paths(&path).any(|d| d.join("gallery-dl").is_file())
}

fn command(
    context: &MediaContext,
    options: &MediaOptions,
    work_dir: Option<&Path>,
) -> Result<Command> {
    if is_missing() {
        return Err(anyhow!(missing()));
    }
    let mut cmd = Command::new("gallery-dl");
    cmd.args(["--no-input", "--no-colors", "-o", "output.mode=pipe"]);
    context.apply(&mut cmd);
    if options.originals_only {
        cmd.args(["-o", "extractor.tumblr.reblogs=false"]);
    }

    // The account linked with `gallery-dl oauth:...` is kept in these two places
    let home = directories::BaseDirs::new()
        .map(|d| d.home_dir().to_path_buf())
        .unwrap_or_default();
    let accounts = home.join(".cache/gallery-dl");
    if accounts.join("cache.sqlite3").is_file() {
        cmd.arg("-o").arg(format!(
            "cache.file={}",
            accounts.join("cache.sqlite3").display()
        ));
    }
    Sandbox {
        cache_dir: &context.cache_dir,
        work_dir,
        file: None,
        readable: &[
            home.join(".config/gallery-dl"),
            home.join(".gallery-dl.conf"),
        ],
        writable: &[accounts],
        cookies_browser: context.cookies_browser(),
    }
    .apply(&mut cmd)?;
    // Each file has to be known as soon as it is ready
    cmd.env("PYTHONUNBUFFERED", "1")
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    Ok(cmd)
}

/// Latest files of a gallery, without downloading them.
pub async fn list_feed(
    url: &str,
    options: &MediaOptions,
    context: &MediaContext,
    max_entries: usize,
) -> Result<Feed> {
    let mut cmd = command(context, options, None)?;
    cmd.arg("--range")
        .arg(format!("1-{max_entries}"))
        .args(["--get-urls", "--", url]);
    let out = cmd.output().await.context("gallery-dl")?;
    let entries: Vec<FeedEntry> = String::from_utf8_lossy(&out.stdout)
        .lines()
        // The lines beginning with `|` are other addresses of the same file
        .filter_map(|line| validate_http_url(line.trim()).ok())
        .map(|u| {
            let mut key = u.clone();
            key.set_query(None);
            FeedEntry {
                key: key.into(),
                title: crate::engine::filename_from_url(u.as_str()),
                url: u.into(),
                available: true,
            }
        })
        .collect();
    if entries.is_empty() && !out.status.success() {
        let errors = String::from_utf8_lossy(&out.stderr);
        return Err(anyhow!(
            "{}",
            errors
                .lines()
                .filter_map(error_text)
                .next_back()
                .unwrap_or(t(
                    "gallery-dl: unknown error",
                    "gallery-dl: errore sconosciuto"
                ))
        ));
    }
    Ok(Feed {
        title: gallery_name(url),
        entries,
    })
}

/// `[tumblr][error] text` → `text`
fn error_text(line: &str) -> Option<&str> {
    line.split_once("][error] ").map(|(_, text)| text.trim())
}

/// Adds what to do to the errors of the contents reserved to signed-in users.
fn explain(error: &str) -> String {
    let lower = error.to_ascii_lowercase();
    if lower.contains("tumblr dashboard") || lower.contains("permission to view this blog") {
        return tr!(
            "This blog can only be seen by signed-in users. Run “gallery-dl oauth:tumblr” in a terminal to link your account, then press Resume",
            "Questo blog è visibile solo a chi ha fatto l'accesso. Lancia «gallery-dl oauth:tumblr» in un terminale per collegare il tuo account, poi premi Riprendi"
        );
    }
    let is_refused = [
        "401",
        "403",
        "authrequired",
        "authorization",
        "authentication",
        "login",
    ]
    .iter()
    .any(|word| lower.contains(word));
    if is_refused {
        return tr!(
            "The site refuses the request ({error}). If it needs an account, sign in with your browser and choose it for the cookies in Settings → Download & Network",
            "Il sito rifiuta la richiesta ({error}). Se serve un account, accedi dal browser e sceglilo per i cookie in Impostazioni → Download & Rete"
        );
    }
    error.to_string()
}

/// `[tumblr][info] Waiting for 5 minutes until 17:30:00 (rate limit)` → the time
fn waiting_until(line: &str) -> Option<&str> {
    line.split_once("Waiting for ")?
        .1
        .split_once(" until ")?
        .1
        .split_whitespace()
        .next()
}

pub struct GalleryProgress<'a> {
    pub files: &'a AtomicU32,
    pub downloaded: &'a AtomicU64,
    pub speed_bps: &'a AtomicU64,
    /// Something the user should know while the download goes on.
    pub note: &'a Mutex<Option<String>>,
    pub cancel_flag: &'a AtomicBool,
    pub cancel_rx: &'a mut watch::Receiver<bool>,
}

/// Downloads everything into `dest`. Returns the path of a downloaded file relative to `dest`, or
/// `None` if stopped.
pub async fn download(
    url: &str,
    dest: &Path,
    options: &MediaOptions,
    speed_limit_bps: Option<u64>,
    context: &MediaContext,
    progress: GalleryProgress<'_>,
) -> Result<Option<PathBuf>> {
    validate_http_url(url)?;
    let mut cmd = command(context, options, Some(dest))?;
    // Relative paths: the destination may only be reachable through its descriptor
    cmd.current_dir(dest).args(["-d", "."]);
    // Tumblr allows a number of requests per day: go on when it lets us
    cmd.args(["-o", "extractor.tumblr.ratelimit=wait"]);
    if let Some(limit) = speed_limit_bps.filter(|l| *l > 0) {
        cmd.arg("--limit-rate").arg(limit.to_string());
    }
    cmd.args(["--", url]);
    let mut child = cmd.spawn().context("gallery-dl")?;
    let stdout = child.stdout.take().context("gallery-dl")?;
    let stderr = child.stderr.take().context("gallery-dl")?;
    let mut paths = BufReader::new(stdout).lines();
    let mut messages = BufReader::new(stderr).lines();

    progress.files.store(0, Ordering::Relaxed);
    progress.downloaded.store(0, Ordering::Relaxed);
    *progress.note.lock().unwrap() = None;
    let mut first: Option<PathBuf> = None;
    let mut last_error: Option<String> = None;
    let mut errors_open = true;
    let mut recent: VecDeque<(Instant, u64)> = VecDeque::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = progress.cancel_rx.changed() => {
                if progress.cancel_flag.load(Ordering::SeqCst) {
                    let _ = child.kill().await;
                    return Ok(None);
                }
            }
            _ = tick.tick() => {
                while recent.front().is_some_and(|(t, _)| t.elapsed() > SPEED_WINDOW) {
                    recent.pop_front();
                }
                let bytes: u64 = recent.iter().map(|(_, b)| b).sum();
                progress.speed_bps.store(bytes / SPEED_WINDOW.as_secs(), Ordering::Relaxed);
            }
            line = messages.next_line(), if errors_open => match line {
                Ok(Some(line)) => {
                    if let Some(e) = error_text(&line) {
                        last_error = Some(explain(e));
                    } else if let Some(time) = waiting_until(&line) {
                        *progress.note.lock().unwrap() = Some(tr!("The site is limiting requests: it resumes by itself at {time}", "Il sito ha messo un limite alle richieste: riprende da solo alle {time}"
                        ));
                    }
                }
                _ => errors_open = false,
            },
            line = paths.next_line() => {
                let Ok(Some(line)) = line else { break };
                let (path, is_new) = match line.strip_prefix("# ") {
                    Some(path) => (path, false),
                    None => (line.as_str(), true),
                };
                if path.trim().is_empty() {
                    continue;
                }
                *progress.note.lock().unwrap() = None;
                progress.files.fetch_add(1, Ordering::Relaxed);
                let size = tokio::fs::metadata(dest.join(path)).await.map_or(0, |m| m.len());
                progress.downloaded.fetch_add(size, Ordering::Relaxed);
                if is_new {
                    recent.push_back((Instant::now(), size));
                }
                first.get_or_insert_with(|| path.trim_start_matches("./").into());
            }
        }
    }
    let status = child.wait().await?;
    if progress.cancel_flag.load(Ordering::SeqCst) {
        return Ok(None);
    }
    while errors_open {
        match messages.next_line().await {
            Ok(Some(line)) => {
                if let Some(e) = error_text(&line) {
                    last_error = Some(explain(e));
                }
            }
            _ => errors_open = false,
        }
    }
    match (first, status.success()) {
        (Some(first), true) => Ok(Some(first)),
        (None, true) => Err(anyhow!(t(
            "No images found at this address",
            "Nessuna immagine trovata a questo indirizzo"
        ))),
        (first, false) => {
            let reason = last_error.unwrap_or_else(|| {
                tr!(
                    "gallery-dl stopped ({status})",
                    "gallery-dl si è fermato ({status})"
                )
            });
            Err(match first {
                Some(_) => anyhow!(tr!(
                    "{reason}. The files already downloaded are in the folder: Resume downloads the missing ones",
                    "{reason}. I file già scaricati sono nella cartella: Riprendi scarica quelli che mancano"
                )),
                None => anyhow!("{reason}"),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_blog_of_a_page() {
        for (page, blog) in [
            ("https://name.tumblr.com", Some("name")),
            ("https://name.tumblr.com/post/123/title", Some("name")),
            ("https://www.tumblr.com/name-2/123/title", Some("name-2")),
            ("https://www.tumblr.com/blog/view/name/123", Some("name")),
            ("https://tumblr.com/@name", Some("name")),
            ("https://www.tumblr.com/dashboard", None),
            ("https://www.tumblr.com/", None),
            ("https://www.tumblr.com/tagged/cats", None),
            ("https://64.media.tumblr.com/abc/s1280x1920/d.jpg", None),
            ("https://notumblr.com/name", None),
        ] {
            let expected = blog.map(|b| format!("https://{b}.tumblr.com/"));
            assert_eq!(gallery_url(page), expected, "{page}");
        }
        assert!(gallery_url("https://www.artstation.com/name").is_some());
        assert!(gallery_url("https://www.artstation.com/").is_none());
        assert!(gallery_url("https://i.imgur.com/abc.jpg").is_none());
        assert_eq!(gallery_name("https://name.tumblr.com/"), "name");
    }

    #[test]
    fn understands_the_messages() {
        let wait = "[tumblr][info] Waiting for 12 minutes until 17:30:05 (rate limit)";
        assert_eq!(waiting_until(wait), Some("17:30:05"));
        assert_eq!(error_text("[tumblr][error] Not found"), Some("Not found"));
        assert_eq!(error_text(wait), None);
    }

    #[test]
    fn explains_refusals() {
        let dashboard =
            "AuthorizationError: This Tumblr is only viewable within the Tumblr dashboard";
        assert!(explain(dashboard).contains("oauth:tumblr"));
        assert!(explain("HttpError: '403 Forbidden' for 'https://x/'").contains("cookies"));
        assert_eq!(
            explain("NotFoundError: user or post"),
            "NotFoundError: user or post"
        );
    }
}
