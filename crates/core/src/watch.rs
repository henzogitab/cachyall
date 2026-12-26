//! "Watch while downloading": gives a video player an address on this computer from which it reads
//! the unfinished file. What it asks for is downloaded first; until it arrives, the player waits.
use crate::engine::LiveMetrics;
use crate::i18n::t;
use crate::vault;
use anyhow::{Result, anyhow};
use ring::rand::{SecureRandom, SystemRandom};
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const BLOCK: usize = 256 * 1024;
const POLL: Duration = Duration::from_millis(100);
/// Without connections for this long the player is considered closed.
const PLAYER_GONE: Duration = Duration::from_secs(60);
const FORGET: Duration = Duration::from_secs(600);

const TYPES: &[(&str, &str)] = &[
    ("mp4", "video/mp4"),
    ("m4v", "video/mp4"),
    ("mkv", "video/x-matroska"),
    ("webm", "video/webm"),
    ("avi", "video/x-msvideo"),
    ("mov", "video/quicktime"),
    ("mpg", "video/mpeg"),
    ("mpeg", "video/mpeg"),
    ("ts", "video/mp2t"),
    ("m2ts", "video/mp2t"),
    ("wmv", "video/x-ms-wmv"),
    ("flv", "video/x-flv"),
    ("ogv", "video/ogg"),
    ("mp3", "audio/mpeg"),
    ("flac", "audio/flac"),
    ("m4a", "audio/mp4"),
    ("ogg", "audio/ogg"),
    ("opus", "audio/ogg"),
    ("wav", "audio/wav"),
];

fn content_type(filename: &str) -> Option<&'static str> {
    let ext = filename.rsplit_once('.')?.1.to_ascii_lowercase();
    TYPES.iter().find(|(e, _)| *e == ext).map(|(_, t)| *t)
}

/// Extension of a video or audio that is a plain file, from its name or else from its type.
/// `None` for the streams made of pieces, and for everything else.
pub fn file_extension(probe: &crate::models::ProbeResult) -> Option<&'static str> {
    let mime = probe.content_type.as_deref().unwrap_or_default();
    let mime = mime.split(';').next().unwrap_or_default().trim();
    let is_media = mime.starts_with("video/") || mime.starts_with("audio/");
    let is_unknown = mime.is_empty() || mime.ends_with("/octet-stream");
    if !(is_media || is_unknown) || mime.contains("mpegurl") {
        return None;
    }
    let name = probe.filename.to_ascii_lowercase();
    TYPES
        .iter()
        .find(|(ext, _)| name.rsplit_once('.').is_some_and(|(_, e)| e == *ext))
        .or_else(|| TYPES.iter().find(|(_, t)| is_media && *t == mime))
        .map(|(ext, _)| *ext)
}

pub fn is_playable(filename: &str) -> bool {
    content_type(filename).is_some()
}

pub(crate) struct Session {
    pub filename: String,
    pub file: File,
    pub size: Option<u64>,
    /// Any part can be asked for; otherwise the file only grows from the beginning.
    pub seekable: bool,
    pub metrics: Arc<LiveMetrics>,
    connections: AtomicU32,
    last_use: Mutex<Instant>,
}

impl Session {
    pub fn new(
        filename: String,
        file: File,
        size: Option<u64>,
        seekable: bool,
        metrics: Arc<LiveMetrics>,
    ) -> Self {
        Self {
            filename,
            file,
            size,
            seekable,
            metrics,
            connections: AtomicU32::new(0),
            last_use: Mutex::new(Instant::now()),
        }
    }

    fn is_complete(&self) -> bool {
        self.metrics.completed.load(Ordering::SeqCst)
    }

    fn is_cancelled(&self) -> bool {
        self.metrics.delete_on_cancel.load(Ordering::SeqCst)
    }

    /// End of the bytes that can be read in a row from `offset`.
    async fn available_until(&self, offset: u64) -> u64 {
        if self.is_complete() {
            return self
                .size
                .or_else(|| Some(self.file.metadata().ok()?.len()))
                .unwrap_or(offset);
        }
        if !self.seekable {
            return self.metrics.downloaded.load(Ordering::SeqCst);
        }
        let pieces = self.metrics.pieces.lock().unwrap().clone();
        match pieces {
            Some(pieces) => pieces.available_until(offset).await,
            None => offset, // Not started yet
        }
    }

    /// Asks for `offset` before anything else, unless it is already on its way.
    async fn hurry(&self, offset: u64) {
        let pieces = self.metrics.pieces.lock().unwrap().clone();
        match pieces {
            Some(pieces) if pieces.is_coming(offset).await => self.metrics.playhead.follow(offset),
            _ => self.metrics.playhead.jump(offset),
        }
    }
}

pub(crate) struct WatchServer {
    port: u16,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

impl WatchServer {
    pub async fn start() -> Result<Arc<Self>> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let server = Arc::new(Self {
            port: listener.local_addr()?.port(),
            sessions: Mutex::new(HashMap::new()),
        });
        let s = Arc::clone(&server);
        tokio::spawn(async move {
            loop {
                // Without players there is nothing to clean up: no wakeups
                let idle = s.sessions.lock().unwrap().is_empty();
                tokio::select! {
                    conn = listener.accept() => {
                        if let Ok((stream, _)) = conn {
                            let s = Arc::clone(&s);
                            tokio::spawn(async move {
                                let _ = s.serve(stream).await;
                            });
                        }
                    }
                    () = tokio::time::sleep(Duration::from_secs(15)), if !idle => s.clean_up(),
                }
            }
        });
        Ok(server)
    }

    /// Address for the player. The random part keeps other programs out.
    pub fn add(&self, session: Session) -> Result<String> {
        let mut token = [0u8; 16];
        SystemRandom::new().fill(&mut token).map_err(|_| {
            anyhow!(t(
                "Random generator not available",
                "Generatore casuale non disponibile"
            ))
        })?;
        let token = vault::hex_encode(&token);
        let mut url = url::Url::parse(&format!("http://127.0.0.1:{}", self.port))?;
        url.path_segments_mut()
            .map_err(|()| anyhow!("Invalid address"))?
            .extend([token.as_str(), session.filename.as_str()]);
        self.sessions
            .lock()
            .unwrap()
            .insert(token, Arc::new(session));
        Ok(url.into())
    }

    fn clean_up(&self) {
        self.sessions.lock().unwrap().retain(|_, s| {
            if s.connections.load(Ordering::SeqCst) > 0 {
                return !s.is_cancelled();
            }
            let unused = s.last_use.lock().unwrap().elapsed();
            if unused > PLAYER_GONE {
                s.metrics.playhead.stop();
            }
            unused < FORGET && !s.is_cancelled()
        });
    }

    async fn serve(&self, mut stream: TcpStream) -> Result<()> {
        let mut head = Vec::new();
        let read_head = async {
            let mut buf = [0u8; 2048];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).await?;
                if n == 0 || head.len() > 16 * 1024 {
                    return Err(anyhow!("Bad request"));
                }
                head.extend_from_slice(&buf[..n]);
            }
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(10), read_head).await??;
        let head = String::from_utf8_lossy(&head).into_owned();
        let mut request = head.split_whitespace();
        let (method, path) = (request.next().unwrap_or(""), request.next().unwrap_or(""));
        let token = path.split('/').nth(1).unwrap_or("");
        let session = self.sessions.lock().unwrap().get(token).cloned();
        let Some(session) = session.filter(|_| matches!(method, "GET" | "HEAD")) else {
            stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await?;
            return Ok(());
        };
        session.connections.fetch_add(1, Ordering::SeqCst);
        let result = send_file(&session, stream, &head, method == "HEAD").await;
        *session.last_use.lock().unwrap() = Instant::now();
        session.connections.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

/// First and last byte requested, `None` if the whole file is.
fn parse_range(head: &str, size: u64) -> Option<(u64, u64)> {
    let value = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("range").then(|| value.trim())
    })?;
    let (start, end) = value.strip_prefix("bytes=")?.split_once('-')?;
    if start.is_empty() {
        let count: u64 = end.parse().ok()?;
        return Some((size.saturating_sub(count), size - 1));
    }
    let end = if end.is_empty() {
        size - 1
    } else {
        end.parse::<u64>().ok()?.min(size - 1)
    };
    Some((start.parse().ok()?, end))
}

async fn send_file(
    session: &Session,
    mut stream: TcpStream,
    head: &str,
    only_head: bool,
) -> Result<()> {
    let kind = content_type(&session.filename).unwrap_or("application/octet-stream");
    let seekable = session.seekable || session.is_complete();
    let range = session
        .size
        .filter(|size| seekable && *size > 0)
        .and_then(|size| Some((parse_range(head, size)?, size)));
    let common = format!("Content-Type: {kind}\r\nConnection: close\r\n");
    let (reply, start, end) = match (range, session.size) {
        (Some(((start, end), size)), _) if start > end => (
            format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{size}\r\nContent-Length: 0\r\n{common}\r\n"
            ),
            0,
            Some(0),
        ),
        (Some(((start, end), size)), _) => (
            format!(
                "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{end}/{size}\r\nContent-Length: {}\r\n{common}\r\n",
                end - start + 1
            ),
            start,
            Some(end + 1),
        ),
        (None, Some(size)) => {
            let ranges = if seekable { "bytes" } else { "none" };
            (
                format!(
                    "HTTP/1.1 200 OK\r\nAccept-Ranges: {ranges}\r\nContent-Length: {size}\r\n{common}\r\n"
                ),
                0,
                Some(size),
            )
        }
        (None, None) => (format!("HTTP/1.1 200 OK\r\n{common}\r\n"), 0, None),
    };
    stream.write_all(reply.as_bytes()).await?;
    if only_head {
        return Ok(());
    }

    let mut buf = vec![0u8; BLOCK];
    let mut at = start;
    let mut hurried = false;
    while end.is_none_or(|end| at < end) {
        if session.is_cancelled() {
            return Ok(());
        }
        // Read before the check below, or the last bytes could be missed
        let complete = session.is_complete();
        let ready = session.available_until(at).await;
        let ready = end.map_or(ready, |end| ready.min(end));
        if ready <= at {
            if complete {
                return Ok(());
            }
            if !hurried && session.seekable {
                session.hurry(at).await;
                hurried = true;
            }
            // Nothing more is expected from the player: a read only ends if it hangs up
            let mut ignored = [0u8; 64];
            tokio::select! {
                () = tokio::time::sleep(POLL) => {}
                n = stream.read(&mut ignored) => if matches!(n, Ok(0) | Err(_)) {
                    return Ok(());
                }
            }
            continue;
        }
        hurried = false;
        let count = ((ready - at) as usize).min(BLOCK);
        session.file.read_exact_at(&mut buf[..count], at)?;
        stream.write_all(&buf[..count]).await?;
        at += count as u64;
        if session.seekable {
            session.metrics.playhead.follow(at);
        }
    }
    stream.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        let h = |r: &str| format!("GET / HTTP/1.1\r\nHost: x\r\nrange: {r}\r\n\r\n");
        assert_eq!(parse_range(&h("bytes=0-"), 100), Some((0, 99)));
        assert_eq!(parse_range(&h("bytes=10-19"), 100), Some((10, 19)));
        assert_eq!(parse_range(&h("bytes=10-500"), 100), Some((10, 99)));
        assert_eq!(parse_range(&h("bytes=-10"), 100), Some((90, 99)));
        assert_eq!(parse_range(&h("other"), 100), None);
        assert_eq!(parse_range("GET / HTTP/1.1\r\n\r\n", 100), None);
        assert!(is_playable("Film.MKV") && !is_playable("a.zip") && !is_playable("mp4"));
    }
}
