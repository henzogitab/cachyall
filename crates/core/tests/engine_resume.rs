use catchyall_core::{
    AddDownloadParams, AppPaths, DaemonEvent, DownloadEngine, DownloadHeaders, DownloadStatus,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Minimal HTTP/1.1 mock server supporting HEAD, GET, Range, Accept-Ranges, and ETag.
async fn spawn_range_server(payload: Arc<Vec<u8>>, chunk_delay_ms: u64) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let data = Arc::clone(&payload);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let is_head = first_line.starts_with("HEAD ");

                let mut range_bounds: Option<(usize, usize)> = None;
                for line in req.lines() {
                    if let Some(val) = line
                        .strip_prefix("Range: bytes=")
                        .or_else(|| line.strip_prefix("range: bytes="))
                    {
                        let mut parts = val.trim().split('-');
                        if let (Some(s), Some(e)) = (parts.next(), parts.next())
                            && let Ok(start) = s.parse::<usize>()
                        {
                            let end = e
                                .parse::<usize>()
                                .unwrap_or(data.len().saturating_sub(1))
                                .min(data.len().saturating_sub(1));
                            range_bounds = Some((start, end));
                        }
                    }
                }

                if is_head {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Length: {}\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: \"test-etag-123\"\r\n\
                         Content-Disposition: attachment; filename=\"sample.bin\"\r\n\
                         Connection: close\r\n\r\n",
                        data.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    return;
                }

                if let Some((start, end)) = range_bounds {
                    let slice = &data[start..=end];
                    let resp = format!(
                        "HTTP/1.1 206 Partial Content\r\n\
                         Content-Length: {}\r\n\
                         Content-Range: bytes {}-{}/{}\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: \"test-etag-123\"\r\n\
                         Connection: close\r\n\r\n",
                        slice.len(),
                        start,
                        end,
                        data.len()
                    );
                    if sock.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    for part in slice.chunks(32 * 1024) {
                        if chunk_delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(chunk_delay_ms)).await;
                        }
                        if sock.write_all(part).await.is_err() {
                            return;
                        }
                    }
                } else {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Length: {}\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: \"test-etag-123\"\r\n\
                         Connection: close\r\n\r\n",
                        data.len()
                    );
                    if sock.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = sock.write_all(&data).await;
                }
            });
        }
    });

    format!("http://{addr}/sample.bin")
}

#[tokio::test]
async fn test_multiconn_pause_resume_separate_partials_and_zero_history() {
    // 2 MiB deterministic test payload
    let payload: Vec<u8> = (0..(2 * 1024 * 1024))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let payload_arc = Arc::new(payload.clone());

    let url = spawn_range_server(payload_arc, 15).await;

    let base_tmp = std::env::temp_dir().join(format!("catchyall-test-{}", uuid::Uuid::new_v4()));
    let partials_dir = base_tmp.join("partials");
    let dest_dir = base_tmp.join("downloads");
    let paths = AppPaths {
        data_dir: base_tmp.clone(),
        default_partials_dir: partials_dir.clone(),
        db_path: base_tmp.join("state.db"),
        socket_path: base_tmp.join("test.sock"),
        default_download_dir: dest_dir.clone(),
        default_video_dir: dest_dir.join("Video"),
        default_audio_dir: dest_dir.join("Music"),
        default_document_dir: dest_dir.join("Documents"),
    };

    let engine = DownloadEngine::new(&paths).unwrap();
    let mut events = engine.subscribe();

    let probe = engine
        .probe_url(&url, &DownloadHeaders::default())
        .await
        .unwrap();
    assert_eq!(probe.total_size, Some(payload.len() as u64));
    assert!(probe.supports_ranges);
    assert_eq!(probe.filename, "sample.bin");

    let id = engine
        .add_download(AddDownloadParams {
            url: url.clone(),
            filename: Some("sample.bin".into()),
            dest_dir: Some(dest_dir.clone()),
            headers: DownloadHeaders::default(),
            start_immediately: true,
            probe: Some(probe),
            confirmation_id: None,
            kind: catchyall_core::DownloadKind::Http,
            media_options: None,
            expected_checksum: None,
            file_password: None,
            privacy: None,
        })
        .await
        .unwrap();

    // Let it download partially, then pause
    tokio::time::sleep(Duration::from_millis(80)).await;
    engine.pause(id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify: destination folder must NOT contain any .part or incomplete file!
    assert!(!dest_dir.join("sample.bin").exists());
    assert!(partials_dir.join(format!("{id}.part")).exists());

    let snaps = engine.snapshots().await;
    assert_eq!(snaps.len(), 1);
    assert_eq!(snaps[0].status, DownloadStatus::Paused);

    // Resume and wait for completion
    engine.resume(id).await.unwrap();

    let completed_path = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(DaemonEvent::DownloadCompleted {
                id: ev_id,
                dest_path,
                ..
            }) = events.recv().await
                && ev_id == id
            {
                return dest_path;
            }
        }
    })
    .await
    .expect("Download did not complete in time");

    // Verify byte-for-byte integrity in dest_dir
    let actual = tokio::fs::read(&completed_path).await.unwrap();
    assert_eq!(actual.len(), payload.len());
    assert_eq!(actual, payload);

    // Verify partials folder is clean
    assert!(!partials_dir.join(format!("{id}.part")).exists());

    // Verify zero-history policy: SQLite has 0 remaining download records
    let remaining = engine.snapshots().await;
    assert!(remaining.is_empty());

    let _ = std::fs::remove_dir_all(&base_tmp);
}
