use catchyall_core::config::validate_http_url;
use catchyall_core::engine::sanitize_filename;
use catchyall_core::vault::{
    decrypt_file_streaming, derive_key, encrypt_file_streaming, random_bytes,
};
use catchyall_core::ytdlp::is_media_url;
use catchyall_core::{
    AddDownloadParams, AppPaths, DownloadEngine, DownloadHeaders, DownloadStatus,
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn url_validation_blocks_flag_injection_and_non_http_schemes() {
    assert!(validate_http_url("--config-locations=/tmp/evil.m3u8").is_err());
    assert!(validate_http_url("-o /tmp/pwn").is_err());
    assert!(validate_http_url("file:///etc/passwd").is_err());
    assert!(validate_http_url("javascript:alert(1)").is_err());
    assert!(validate_http_url("").is_err());
    assert!(validate_http_url("https://example.com/archive.tgz").is_ok());
    assert!(validate_http_url("http://127.0.0.1:8080/test.bin").is_ok());
}

#[test]
fn is_media_url_rejects_flag_injection_and_query_spoofing() {
    assert!(!is_media_url("--config-locations=/home/u/Downloads/x.m3u8"));
    assert!(!is_media_url("file:///tmp/video.m3u8"));
    assert!(!is_media_url("https://example.com/download?next=fake.m3u8"));
    assert!(is_media_url(
        "https://cdn.example.com/live/master.m3u8?token=abc"
    ));
    assert!(is_media_url("https://www.youtube.com/watch?v=dQw4w9WgXcQ"));
}

#[test]
fn sanitize_filename_blocks_traversal() {
    assert_eq!(
        sanitize_filename("../../.config/autostart/evil.desktop"),
        "evil.desktop"
    );
    assert_eq!(sanitize_filename(".."), "download.bin");
    assert_eq!(sanitize_filename("a/b/c\0.txt"), "c_.txt");
}

#[test]
fn vault_decrypt_failure_preserves_existing_destination_file() {
    let dir = std::env::temp_dir().join(format!("catchyall-atomic-dec-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

    let src = dir.join("secret.bin");
    let vault = dir.join("ca_atomic.cachyvault");
    let existing_dst = dir.join("important.bin");
    std::fs::write(&src, b"top secret payload").unwrap();
    std::fs::write(&existing_dst, b"DO NOT LOSE THIS EXISTING FILE").unwrap();

    let salt: [u8; 16] = random_bytes().unwrap();
    let good_key = derive_key("good-pass", &salt);
    let bad_key = derive_key("wrong-pass", &salt);

    encrypt_file_streaming(&src, &vault, &good_key, true, &salt).unwrap();

    // Failed decryption must NOT truncate or delete `existing_dst`
    assert!(decrypt_file_streaming(&vault, &existing_dst, &bad_key).is_err());
    assert_eq!(
        std::fs::read(&existing_dst).unwrap(),
        b"DO NOT LOSE THIS EXISTING FILE"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn multi_chunk_rejects_http_200_on_range_request() {
    let payload = vec![0xABu8; 1024 * 1024]; // 1 MiB (> MIN_MULTI_CONN_SIZE)
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let payload_len = payload.len();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let data = payload.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("HEAD ") {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {payload_len}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    // Misbehaving server: ignores Range header and sends 200 OK full body!
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {payload_len}\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.write_all(&data).await;
                }
            });
        }
    });

    let base_tmp =
        std::env::temp_dir().join(format!("catchyall-200-test-{}", uuid::Uuid::new_v4()));
    let dest_dir = base_tmp.join("downloads");
    let paths = AppPaths {
        data_dir: base_tmp.clone(),
        default_partials_dir: base_tmp.join("partials"),
        db_path: base_tmp.join("state.db"),
        socket_path: base_tmp.join("test.sock"),
        default_download_dir: dest_dir.clone(),
        default_video_dir: dest_dir.join("Video"),
        default_audio_dir: dest_dir.join("Music"),
        default_document_dir: dest_dir.join("Documents"),
    };

    let engine = DownloadEngine::new(&paths).unwrap();
    let url = format!("http://{addr}/corrupt.bin");
    let probe = engine
        .probe_url(&url, &DownloadHeaders::default())
        .await
        .unwrap();

    let id = engine
        .add_download(AddDownloadParams {
            url,
            filename: Some("corrupt.bin".into()),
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

    // Wait for engine to mark it Error instead of finalizing corrupted data
    let mut saw_error = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let snaps = engine.snapshots().await;
        if let Some(s) = snaps.iter().find(|d| d.id == id)
            && s.status == DownloadStatus::Error
        {
            saw_error = true;
            break;
        }
    }
    assert!(
        saw_error,
        "Expected HTTP 200 on Range chunk to fail with Error"
    );
    assert!(!dest_dir.join("corrupt.bin").exists());

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn single_stream_rejects_truncated_eof() {
    let declared_len: usize = 500 * 1024; // 500 KiB (< MIN_MULTI_CONN_SIZE -> single stream)
    let partial_body = vec![0x42u8; 150 * 1024]; // Only 150 KiB sent before abrupt EOF

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let body = partial_body.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("HEAD ") {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {declared_len}\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    // Sends 200 OK without Content-Length and closes early at 150 KiB
                    let resp = "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n";
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                }
            });
        }
    });

    let base_tmp =
        std::env::temp_dir().join(format!("catchyall-trunc-test-{}", uuid::Uuid::new_v4()));
    let dest_dir = base_tmp.join("downloads");
    let paths = AppPaths {
        data_dir: base_tmp.clone(),
        default_partials_dir: base_tmp.join("partials"),
        db_path: base_tmp.join("state.db"),
        socket_path: base_tmp.join("test.sock"),
        default_download_dir: dest_dir.clone(),
        default_video_dir: dest_dir.join("Video"),
        default_audio_dir: dest_dir.join("Music"),
        default_document_dir: dest_dir.join("Documents"),
    };

    let engine = DownloadEngine::new(&paths).unwrap();
    let url = format!("http://{addr}/truncated.bin");
    let probe = engine
        .probe_url(&url, &DownloadHeaders::default())
        .await
        .unwrap();

    let id = engine
        .add_download(AddDownloadParams {
            url,
            filename: Some("truncated.bin".into()),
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

    // Retries take 1+3+6s = 10s, then must settle into Error (never finalize!)
    let mut saw_error = false;
    for _ in 0..140 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let snaps = engine.snapshots().await;
        if let Some(s) = snaps.iter().find(|d| d.id == id)
            && s.status == DownloadStatus::Error
        {
            saw_error = true;
            break;
        }
    }
    assert!(
        saw_error,
        "Expected truncated single-stream download to fail with Error"
    );
    assert!(!dest_dir.join("truncated.bin").exists());

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[test]
fn vault_streaming_reencrypt_zero_plaintext_roundtrip() {
    use catchyall_core::vault::reencrypt_file_streaming;

    let dir = std::env::temp_dir().join(format!("catchyall-reenc-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

    let payload: Vec<u8> = (0..(180 * 1024))
        .map(|i| ((i * 17 + 3) % 251) as u8)
        .collect();
    let plain_path = dir.join("orig.bin");
    let v1_path = dir.join("v1.cachyvault");
    let v2_path = dir.join("v2.cachyvault");
    let dec_path = dir.join("dec.bin");
    std::fs::write(&plain_path, &payload).unwrap();

    let s1: [u8; 16] = random_bytes().unwrap();
    let s2: [u8; 16] = random_bytes().unwrap();
    let k1 = derive_key("first-master", &s1);
    let k2 = derive_key("second-master", &s2);

    encrypt_file_streaming(&plain_path, &v1_path, &k1, false, &[0u8; 16]).unwrap();
    let n = reencrypt_file_streaming(&v1_path, &v2_path, &k1, &k2).unwrap();
    assert_eq!(n, payload.len() as u64);

    // Old key can no longer decrypt v2, new key decrypts exact bytes
    assert!(decrypt_file_streaming(&v2_path, &dec_path, &k1).is_err());
    assert_eq!(
        decrypt_file_streaming(&v2_path, &dec_path, &k2).unwrap(),
        payload.len() as u64
    );
    assert_eq!(std::fs::read(&dec_path).unwrap(), payload);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn percent_decode_handles_trailing_encoded_byte() {
    use catchyall_core::engine::filename_from_url;
    assert_eq!(
        filename_from_url("https://example.com/archive%41"),
        "archiveA"
    );
}

#[tokio::test]
async fn crash_in_phase1_orphaned_reenc_is_deleted_not_applied() {
    use catchyall_core::VaultRecord;
    use catchyall_core::db::Database;
    use catchyall_core::vault::{VaultMetadata, encrypt_metadata, init_master_passphrase};

    let base_tmp =
        std::env::temp_dir().join(format!("catchyall-reenc-crash-{}", uuid::Uuid::new_v4()));
    let dest_dir = base_tmp.join("downloads");
    std::fs::create_dir_all(&dest_dir).unwrap();
    let paths = AppPaths {
        data_dir: base_tmp.clone(),
        default_partials_dir: base_tmp.join("partials"),
        db_path: base_tmp.join("state.db"),
        socket_path: base_tmp.join("test.sock"),
        default_download_dir: dest_dir.clone(),
        default_video_dir: dest_dir.join("Video"),
        default_audio_dir: dest_dir.join("Music"),
        default_document_dir: dest_dir.join("Documents"),
    };

    // Setup DB with a real vault item encrypted with the OLD master key
    let db = Database::open(&paths.db_path).unwrap();
    let (_salt, _ver, old_key) = init_master_passphrase("old-master").unwrap();
    let plain_src = base_tmp.join("orig.bin");
    let orig_payload = vec![0x77u8; 200_000];
    std::fs::write(&plain_src, &orig_payload).unwrap();

    let vault_path = dest_dir.join("ca_crash01.cachyvault");
    encrypt_file_streaming(&plain_src, &vault_path, &old_key, false, &[0u8; 16]).unwrap();
    let orig_vault_bytes = std::fs::read(&vault_path).unwrap();
    let (nonce_hex, meta_cipher_hex) = encrypt_metadata(
        &old_key,
        &VaultMetadata {
            original_filename: "orig.bin".into(),
        },
    )
    .unwrap();
    db.insert_vault_item(&VaultRecord {
        id: uuid::Uuid::new_v4(),
        vault_path: vault_path.clone(),
        dest_dir: dest_dir.clone(),
        size_bytes: orig_payload.len() as u64,
        content_encrypted: true,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex,
        meta_cipher_hex,
        created_at: 0,
    })
    .unwrap();
    drop(db);

    // Simulate crash in Phase 1 (BEFORE SQLite commit): half-written 1000-byte .reenc left on disk
    let reenc_path = vault_path.with_extension("cachyvault.reenc");
    std::fs::write(&reenc_path, vec![0xFFu8; 1000]).unwrap();

    // Starting DownloadEngine must DELETE the uncommitted .reenc and PRESERVE the original vault!
    let _engine = DownloadEngine::new(&paths).unwrap();
    assert!(!reenc_path.exists(), "Orphaned .reenc must be removed");
    assert_eq!(
        std::fs::read(&vault_path).unwrap(),
        orig_vault_bytes,
        "Original vault file must remain completely untouched"
    );

    let _ = std::fs::remove_dir_all(&base_tmp);
}
