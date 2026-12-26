//! Followed links. A stub `yt-dlp` is put in PATH, so this file must contain a single test.
use catchyall_core::*;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Lists `FEED` (JSON) and "downloads" anything.
const YTDLP: &str = r#"#!/bin/bash
[ "$1" = "--version" ] && { echo 2026.01.01; exit; }
[ "$1" = "--dump-single-json" ] && { cat "FEED"; exit; }
while [ $# -gt 0 ]; do [ "$1" = "-o" ] && out="$2"; shift; done
base="${out%.%(ext)s}"
mkdir -p "$(dirname "$base")"
echo video > "$base.mp4"
"#;

fn feed(path: &Path, ids: &[&str]) {
    let entries: Vec<_> = ids
        .iter()
        .map(|id| {
            let (id, live) = match id.strip_suffix('*') {
                Some(id) => (id, "is_upcoming"),
                None => (*id, "not_live"),
            };
            serde_json::json!({
                "id": id, "title": format!("Video/{id}"), "live_status": live,
                "url": format!("https://www.youtube.com/watch?v={id}"),
            })
        })
        .collect();
    let json = serde_json::json!({
        "_type": "playlist", "title": "Channel - Videos", "channel": "Channel", "entries": entries,
    });
    std::fs::write(path, json.to_string()).unwrap();
}

/// Waits for the end of a check requested now.
async fn check(eng: &Arc<DownloadEngine>, id: uuid::Uuid) -> Follow {
    let mut rx = eng.subscribe();
    eng.check_follow_now(id).unwrap();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        if let DaemonEvent::FollowsUpdated { items } = ev.expect("no check").unwrap() {
            return items.into_iter().find(|f| f.id == id).unwrap();
        }
    }
}

async fn files(dir: &Path, expected: usize) -> Vec<String> {
    let mut names = Vec::new();
    for _ in 0..60 {
        names = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        if names.len() >= expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    names
}

#[test]
fn only_news_is_downloaded() {
    let base = std::env::temp_dir().join(format!("catchyall-follow-{}", uuid::Uuid::new_v4()));
    // The stub is confined too: this is a folder it can read
    let (bin, cache) = (base.join("bin"), base.join("media-cache"));
    let list = cache.join("feed.json");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    let ytdlp = YTDLP.replace("FEED", list.to_str().unwrap());
    for (name, body) in [
        ("yt-dlp", ytdlp.as_str()),
        ("ffmpeg", "#!/bin/bash\necho ffmpeg version 7\n"),
    ] {
        let p = bin.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    // SAFETY: single test in this binary and no other thread is running yet.
    unsafe {
        std::env::set_var("PATH", path);
    }

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let paths = AppPaths {
            data_dir: base.clone(),
            default_partials_dir: base.join("partials"),
            db_path: base.join("state.db"),
            socket_path: base.join("t.sock"),
            default_download_dir: base.join("dl"),
            default_video_dir: base.join("dl"),
            default_audio_dir: base.join("dl"),
            default_document_dir: base.join("dl"),
        };
        let eng = DownloadEngine::new(&paths).unwrap();
        let dest = base.join("channel");
        let new = |url: &str, dest: &Path| NewFollow {
            url: url.into(),
            interval_minutes: 1,
            dest_dir: dest.into(),
            media_options: None,
            auto_download: true,
        };

        // An empty list is not something that can be followed
        feed(&list, &[]);
        let channel = "https://www.youtube.com/@channel";
        assert!(eng.add_follow(new(channel, &dest)).await.is_err());
        assert!(eng.list_follows().unwrap().is_empty());

        feed(&list, &["b", "a"]);
        let f = eng.add_follow(new(channel, &dest)).await.unwrap();
        assert_eq!((f.title.as_str(), f.interval_minutes), ("Channel", 15));
        assert!(f.url.ends_with("/@channel/videos"));
        assert!(eng.add_follow(new(channel, &dest)).await.is_err(), "twice");

        // Nothing new: the existing videos are not downloaded
        assert!(check(&eng, f.id).await.last_error.is_none());
        assert!(eng.snapshots().await.is_empty());

        // "d" is only announced
        feed(&list, &["d*", "c", "b", "a"]);
        check(&eng, f.id).await;
        assert_eq!(files(&dest, 1).await.len(), 1);
        // "d" comes out, "c" is not downloaded twice even if its file is gone
        std::fs::remove_dir_all(&dest).unwrap();
        feed(&list, &["d", "c", "b", "a"]);
        check(&eng, f.id).await;
        let names = files(&dest, 1).await;
        assert!(names.len() == 1 && names[0].contains('d'), "{names:?}");

        // A failed check says why and forgets nothing
        std::fs::write(&list, "not json").unwrap();
        assert!(check(&eng, f.id).await.last_error.is_some());

        // "Only tell me": added on hold
        eng.update_follow(f.id, 30, false, false).unwrap();
        feed(&list, &["e", "d", "c", "b", "a"]);
        assert!(check(&eng, f.id).await.last_error.is_none());
        let pending = eng.snapshots().await;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].status, DownloadStatus::Paused);
        eng.cancel(pending[0].id).await.unwrap();

        // An avalanche of news is not started by itself
        eng.update_follow(f.id, 30, true, false).unwrap();
        let many: Vec<String> = (0..12).map(|i| format!("n{i}")).collect();
        feed(&list, &many.iter().map(String::as_str).collect::<Vec<_>>());
        check(&eng, f.id).await;
        let pending = eng.snapshots().await;
        assert_eq!(pending.len(), 12);
        assert!(pending.iter().all(|d| d.status == DownloadStatus::Paused));
        for d in pending {
            eng.cancel(d.id).await.unwrap();
        }

        // No title or address of what was seen is stored
        let raw = std::fs::read(base.join("state.db")).unwrap();
        assert!(!raw.windows(9).any(|w| w == b"watch?v=a"));

        // A file: downloaded again when its version changes
        let version = Arc::new(Mutex::new(1));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/program.zip", l.local_addr().unwrap());
        let v = version.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let v = *v.lock().unwrap();
                tokio::spawn(async move {
                    let mut b = vec![0u8; 8192];
                    let n = s.read(&mut b).await.unwrap_or(0);
                    let head = b[..n].starts_with(b"HEAD");
                    let body = if head { String::new() } else { format!("ver{v}") };
                    let r = format!("HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"v{v}\"\r\nConnection: close\r\n\r\n{body}");
                    let _ = s.write_all(r.as_bytes()).await;
                });
            }
        });
        let dest = base.join("file");
        let g = eng.add_follow(new(&url, &dest)).await.unwrap();
        assert_eq!(g.kind, FollowKind::File);
        check(&eng, g.id).await;
        assert!(eng.snapshots().await.is_empty());
        *version.lock().unwrap() = 2;
        check(&eng, g.id).await;
        assert_eq!(files(&dest, 1).await, ["program.zip"]);

        // Unfollowing also forgets what was seen
        eng.remove_follow(f.id).unwrap();
        eng.remove_follow(g.id).unwrap();
        assert!(eng.list_follows().unwrap().is_empty());
        eng.shutdown().await;
        let db = rusqlite::Connection::open(base.join("state.db")).unwrap();
        let left: i64 = db
            .query_row("SELECT count(*) FROM follow_seen", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0);
    });
    let _ = std::fs::remove_dir_all(base);
}
