//! Automatic verification against the checksum published next to a file.
use catchyall_core::*;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const GOOD: &[u8] = b"the right content";
const BAD: &[u8] = b"corrupted content";

fn sha256(data: &[u8]) -> String {
    catchyall_core::vault::hex_encode(ring::digest::digest(&ring::digest::SHA256, data).as_ref())
}

type Files = Arc<Mutex<HashMap<&'static str, Vec<u8>>>>;

/// Serves `files`; `/redirect/x` redirects to `/signed?file=x`. Records every request.
async fn server(files: Files) -> (String, Arc<Mutex<Vec<String>>>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let log = Arc::new(Mutex::new(Vec::new()));
    let requests = log.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let (files, log) = (files.clone(), log.clone());
            tokio::spawn(async move {
                let mut b = vec![0u8; 8192];
                let n = s.read(&mut b).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&b[..n]).to_string();
                let path = req.split(' ').nth(1).unwrap_or("").to_string();
                let body = files.lock().unwrap().get(path.as_str()).cloned();
                let resp = match body {
                    Some(body) => {
                        let mut r = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Disposition: attachment; filename=\"f.zip\"\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .into_bytes();
                        if !req.starts_with("HEAD") {
                            r.extend(body);
                        }
                        r
                    }
                    None => {
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec()
                    }
                };
                log.lock().unwrap().push(req);
                let _ = s.write_all(&resp).await;
            });
        }
    });
    (base, requests)
}

struct Env {
    base: PathBuf,
    dl: PathBuf,
    engine: Arc<DownloadEngine>,
}

fn env() -> Env {
    let base = std::env::temp_dir().join(format!("catchyall-integrity-{}", uuid::Uuid::new_v4()));
    let dl = base.join("dl");
    let engine = DownloadEngine::new(&AppPaths {
        data_dir: base.clone(),
        default_partials_dir: base.join("partials"),
        db_path: base.join("state.db"),
        socket_path: base.join("t.sock"),
        default_download_dir: dl.clone(),
        default_video_dir: dl.clone(),
        default_audio_dir: dl.clone(),
        default_document_dir: dl.clone(),
    })
    .unwrap();
    Env { base, dl, engine }
}

async fn add(e: &Env, url: String, original: Option<String>) -> uuid::Uuid {
    let probe = original.map(|original| ProbeResult {
        url: original,
        final_url: url.clone(),
        filename: "f.zip".into(),
        total_size: Some(GOOD.len() as u64),
        supports_ranges: false,
        etag: None,
        last_modified: None,
        content_type: None,
        mirrors: Vec::new(),
        checksum: None,
    });
    e.engine
        .add_download(AddDownloadParams {
            url,
            filename: Some("name of my choice.zip".into()),
            dest_dir: Some(e.dl.clone()),
            headers: DownloadHeaders {
                cookie: Some("session=secret".into()),
                ..Default::default()
            },
            start_immediately: true,
            probe,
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

/// Outcome of the next download: `Some(checksum_verified)`, or `None` if it did not complete.
async fn outcome(rx: &mut tokio::sync::broadcast::Receiver<DaemonEvent>) -> Option<Option<bool>> {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(DaemonEvent::DownloadCompleted {
                checksum_verified, ..
            }) = rx.recv().await
            {
                return checksum_verified;
            }
        }
    })
    .await
    .ok()
}

#[tokio::test]
async fn published_checksum_is_verified_without_leaking_cookies() {
    let files: Files = Default::default();
    let (base, log) = server(files.clone()).await;
    let e = env();
    let mut rx = e.engine.subscribe();

    // Nothing published: the download completes, unverified
    files.lock().unwrap().insert("/a/f.zip", GOOD.into());
    add(&e, format!("{base}/a/f.zip"), None).await;
    assert_eq!(outcome(&mut rx).await, Some(None));

    // Listed in SHA256SUMS
    files.lock().unwrap().insert(
        "/a/SHA256SUMS",
        format!("{}  g.zip\n{} *f.zip\n", sha256(BAD), sha256(GOOD)).into(),
    );
    add(&e, format!("{base}/a/f.zip"), None).await;
    assert_eq!(outcome(&mut rx).await, Some(Some(true)));

    // Behind a redirect to a signed link, as on GitHub: found next to the original one
    files.lock().unwrap().insert("/signed?sig=1", GOOD.into());
    files
        .lock()
        .unwrap()
        .insert("/rel/f.zip.sha256", sha256(GOOD).into());
    add(
        &e,
        format!("{base}/signed?sig=1"),
        Some(format!("{base}/rel/f.zip")),
    )
    .await;
    assert_eq!(outcome(&mut rx).await, Some(Some(true)));

    for req in log.lock().unwrap().iter() {
        let path = req.split(' ').nth(1).unwrap().to_lowercase();
        if path.contains("sha") || path.contains("checksum") {
            assert!(!req.contains("secret"), "cookie sent: {req}");
        }
    }
    let _ = std::fs::remove_dir_all(&e.base);
}

#[tokio::test]
async fn corrupted_file_can_be_downloaded_again_or_kept() {
    let files: Files = Default::default();
    let (base, _) = server(files.clone()).await;
    let e = env();
    let mut rx = e.engine.subscribe();
    let target = e.dl.join("name of my choice.zip");
    files.lock().unwrap().insert("/f.zip", BAD.into());
    files
        .lock()
        .unwrap()
        .insert("/f.zip.sha256", format!("{}  f.zip", sha256(GOOD)).into());

    let id = add(&e, format!("{base}/f.zip"), None).await;
    assert_eq!(outcome(&mut rx).await, None);
    let s = &e.engine.snapshots().await[0];
    assert!(s.checksum_failed && s.status == DownloadStatus::Error);
    assert!(!target.exists(), "a corrupted file must not be delivered");

    // The server is fixed: resuming downloads the whole file again
    files.lock().unwrap().insert("/f.zip", GOOD.into());
    e.engine.resume(id).await.unwrap();
    assert_eq!(outcome(&mut rx).await, Some(Some(true)));
    assert_eq!(std::fs::read(&target).unwrap(), GOOD);
    std::fs::remove_file(&target).unwrap();

    // Kept as it is
    files.lock().unwrap().insert("/f.zip", BAD.into());
    let id = add(&e, format!("{base}/f.zip"), None).await;
    assert!(e.engine.keep_despite_checksum(id).await.is_err());
    assert_eq!(outcome(&mut rx).await, None);
    e.engine.keep_despite_checksum(id).await.unwrap();
    assert_eq!(outcome(&mut rx).await, Some(None));
    assert_eq!(std::fs::read(&target).unwrap(), BAD);

    // Turned off
    let mut s = e.engine.get_settings().await;
    s.auto_verify_checksum = false;
    e.engine.update_settings(s).await.unwrap();
    add(&e, format!("{base}/f.zip"), None).await;
    assert_eq!(outcome(&mut rx).await, Some(None));
    let _ = std::fs::remove_dir_all(&e.base);
}
