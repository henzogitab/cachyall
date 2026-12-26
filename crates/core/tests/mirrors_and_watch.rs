//! Downloads from several servers (Metalink), and playback of an unfinished file.
use catchyall_core::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MB: usize = 1024 * 1024;

/// Different in every point, to notice bytes in the wrong place.
fn content(size: usize) -> Vec<u8> {
    (0..size / 4)
        .flat_map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes())
        .collect()
}

fn sha256(data: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, data)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

struct Server {
    url: String,
    sent: Arc<AtomicU64>,
}

/// Serves `body` at any path, with ranges. `limit`: bytes per second for each connection.
/// `broken`: the file is announced but its parts fail.
async fn serve(body: Arc<Vec<u8>>, limit: Option<usize>, broken: bool) -> Server {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let sent = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&sent);
    tokio::spawn(async move {
        loop {
            let (s, _) = l.accept().await.unwrap();
            tokio::spawn(answer(s, body.clone(), limit, broken, counter.clone()));
        }
    });
    Server { url, sent }
}

async fn answer(
    mut s: TcpStream,
    body: Arc<Vec<u8>>,
    limit: Option<usize>,
    broken: bool,
    sent: Arc<AtomicU64>,
) -> Option<()> {
    let mut req = Vec::new();
    while !req.ends_with(b"\r\n\r\n") {
        req.push(s.read_u8().await.ok()?);
    }
    let req = String::from_utf8(req).unwrap().to_ascii_lowercase();
    assert!(!req.contains("cookie-value"), "cookies sent to a mirror");
    let range = req
        .split("range: bytes=")
        .nth(1)
        .and_then(|r| r.split("\r\n").next())
        .and_then(|r| r.split_once('-'))
        .map(|(a, b)| (a.parse().unwrap(), b.parse().unwrap_or(body.len() - 1)));
    let (status, a, b) = match range {
        Some((_, b)) if broken && b > 0 => ("503 Busy", 0, 0),
        Some((a, b)) => ("206 Partial Content", a, b),
        None => ("200 OK", 0, body.len() - 1),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {a}-{b}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
        b - a + 1
    );
    s.write_all(head.as_bytes()).await.ok()?;
    if req.starts_with("head") {
        return None;
    }
    for part in body[a..=b].chunks(64 * 1024) {
        s.write_all(part).await.ok()?;
        sent.fetch_add(part.len() as u64, Ordering::SeqCst);
        if let Some(limit) = limit {
            tokio::time::sleep(Duration::from_secs_f64(part.len() as f64 / limit as f64)).await;
        }
    }
    Some(())
}

fn engine(name: &str) -> (PathBuf, Arc<DownloadEngine>) {
    let base = std::env::temp_dir().join(format!("catchyall-{name}-{}", uuid::Uuid::new_v4()));
    let dl = base.join("dl");
    let paths = AppPaths {
        data_dir: base.clone(),
        default_partials_dir: base.join("partials"),
        db_path: base.join("state.db"),
        socket_path: base.join("t.sock"),
        default_download_dir: dl.clone(),
        default_video_dir: dl.clone(),
        default_audio_dir: dl.clone(),
        default_document_dir: dl,
    };
    std::fs::create_dir_all(&base).unwrap();
    (base, DownloadEngine::new(&paths).unwrap())
}

async fn add(eng: &Arc<DownloadEngine>, base: &Path, url: String) -> uuid::Uuid {
    let headers = DownloadHeaders::default();
    let url_is_list = url.ends_with(".meta4");
    let probe = eng.probe_url(&url, &headers).await.unwrap();
    eng.add_download(AddDownloadParams {
        url,
        filename: None,
        dest_dir: Some(base.join("dl")),
        headers: DownloadHeaders {
            cookie: url_is_list.then(|| "a=cookie-value".into()),
            ..headers
        },
        start_immediately: true,
        probe: Some(probe),
        confirmation_id: None,
        kind: DownloadKind::Http,
        media_options: None,
        expected_checksum: None,
        file_password: None,
        privacy: None,
    })
    .await
    .unwrap()
}

/// Waits for the end, successful or not.
async fn finish(eng: &Arc<DownloadEngine>) -> Option<DownloadSnapshot> {
    for _ in 0..600 {
        let list = eng.snapshots().await;
        match list.into_iter().next() {
            None => return None,
            Some(d) if d.status == DownloadStatus::Error => return Some(d),
            Some(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    panic!("too slow");
}

async fn metalink(servers: &[&Server], name: &str, body: &[u8]) -> Server {
    let urls: String = servers
        .iter()
        .enumerate()
        .map(|(i, s)| format!("<url priority=\"{}\">{}/{name}</url>", i + 1, s.url))
        .collect();
    let xml = format!(
        "<metalink xmlns=\"urn:ietf:params:xml:ns:metalink\"><file name=\"{name}\"><size>{}</size><hash type=\"sha-256\">{}</hash>{urls}</file></metalink>",
        body.len(),
        sha256(body)
    );
    serve(Arc::new(xml.into_bytes()), None, false).await
}

#[tokio::test(flavor = "multi_thread")]
async fn metalink_uses_every_good_server() {
    let (base, eng) = engine("mirrors");
    let body = Arc::new(content(24 * MB));
    let a = serve(body.clone(), Some(6 * MB), false).await;
    let b = serve(body.clone(), Some(6 * MB), false).await;
    let broken = serve(body.clone(), None, true).await;
    let other = serve(Arc::new(content(10 * MB)), None, false).await;
    let list = metalink(&[&a, &broken, &other, &b], "sample.iso", &body).await;

    add(&eng, &base, format!("{}/sample.iso.meta4", list.url)).await;
    assert_eq!(eng.snapshots().await[0].filename, "sample.iso");
    assert_eq!(eng.snapshots().await[0].servers, 4);
    let failed = finish(&eng).await;
    assert!(failed.is_none(), "{failed:?}");
    assert!(std::fs::read(base.join("dl/sample.iso")).unwrap() == *body);
    for s in [&a, &b] {
        let sent = s.sent.load(Ordering::SeqCst) as usize;
        assert!(sent > 4 * MB, "only {sent} bytes from {}", s.url);
    }
    eng.shutdown().await;
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_with_a_different_file_is_found_out() {
    let (base, eng) = engine("badmirror");
    let body = Arc::new(content(24 * MB));
    let mut wrong = body.to_vec();
    wrong[1000..].iter_mut().step_by(1000).for_each(|b| *b ^= 1);
    let good = serve(body.clone(), Some(8 * MB), false).await;
    let bad = serve(Arc::new(wrong), None, false).await;
    let list = metalink(&[&good, &bad], "sample.iso", &body).await;
    let id = add(&eng, &base, format!("{}/sample.iso.meta4", list.url)).await;
    let failed = finish(&eng).await.expect("the mismatch was not noticed");
    assert!(failed.checksum_failed);
    assert_eq!(failed.servers, 1, "the other servers are no longer trusted");
    // Trying again works, from the main server only
    eng.resume(id).await.unwrap();
    assert!(finish(&eng).await.is_none());
    assert!(std::fs::read(base.join("dl/sample.iso")).unwrap() == *body);
    eng.shutdown().await;
    let _ = std::fs::remove_dir_all(base);
}

/// Reads `count` bytes from `at`, like a player that jumps.
async fn play(url: &str, at: usize, count: usize) -> Vec<u8> {
    let address = url.trim_start_matches("http://").split('/').next().unwrap();
    let path = url.split_once(address).unwrap().1;
    let mut s = TcpStream::connect(address).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nRange: bytes={at}-\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(s.read_u8().await.unwrap());
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("HTTP/1.1 206"), "{head}");
    let mut data = vec![0; count];
    s.read_exact(&mut data).await.unwrap();
    data
}

#[tokio::test(flavor = "multi_thread")]
async fn watching_puts_the_player_first() {
    let (base, eng) = engine("watch");
    let body = Arc::new(content(160 * MB));
    // 2 MB/s for each connection: the whole file would take 10 seconds or more
    let s = serve(body.clone(), Some(2 * MB), false).await;
    let id = add(&eng, &base, format!("{}/film.mkv", s.url)).await;
    let url = eng.watch(id).await.unwrap();
    assert!(url.starts_with("http://127.0.0.1:") && url.ends_with("/film.mkv"));

    // Beginning, end (where players look for the index) and a jump to a point not there yet
    for (at, count) in [(0, 3 * MB), (160 * MB - 1000, 1000), (111 * MB + 7, 3 * MB)] {
        let start = Instant::now();
        let data = play(&url, at, count).await;
        assert!(data == body[at..at + count], "wrong bytes at {at}");
        assert!(
            start.elapsed() < Duration::from_secs(4),
            "{at}: {:?}",
            start.elapsed()
        );
    }
    assert!(!eng.snapshots().await.is_empty(), "too fast to prove it");

    // Reading goes on while the download ends and the file is moved to its folder
    let rest = play(&url, 20 * MB, 140 * MB).await;
    assert!(rest == body[20 * MB..]);
    assert!(finish(&eng).await.is_none());
    assert!(std::fs::read(base.join("dl/film.mkv")).unwrap() == *body);
    assert!(play(&url, 5, 100).await == body[5..105]);
    assert!(eng.watch(id).await.is_err());

    // Without the random part of the address nothing is served
    let address = url.trim_start_matches("http://").split('/').next().unwrap();
    let mut s = TcpStream::connect(address).await.unwrap();
    s.write_all(b"GET /x/film.mkv HTTP/1.1\r\n\r\n")
        .await
        .unwrap();
    let mut reply = String::new();
    s.read_to_string(&mut reply).await.unwrap();
    assert!(reply.starts_with("HTTP/1.1 404"));
    eng.shutdown().await;
    let _ = std::fs::remove_dir_all(base);
}
