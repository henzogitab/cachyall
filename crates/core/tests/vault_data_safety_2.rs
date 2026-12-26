use catchyall_core::db::Database;
use catchyall_core::vault::*;
use catchyall_core::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Env {
    base: PathBuf,
    disk: PathBuf,
    paths: AppPaths,
}
fn env() -> Env {
    let base =
        std::env::temp_dir().join(format!("catchyall-vault-safety-{}", uuid::Uuid::new_v4()));
    let disk = base.join("disk");
    std::fs::create_dir_all(&disk).unwrap();
    let paths = AppPaths {
        data_dir: base.clone(),
        default_partials_dir: base.join("partials"),
        db_path: base.join("state.db"),
        socket_path: base.join("t.sock"),
        default_download_dir: disk.clone(),
        default_video_dir: disk.clone(),
        default_audio_dir: disk.clone(),
        default_document_dir: disk.clone(),
    };
    Env { base, disk, paths }
}
fn key_of(s: &Settings, pw: &str) -> [u8; 32] {
    verify_master_passphrase_with_iters(
        pw,
        s.privacy.master_salt.as_ref().unwrap(),
        s.privacy.master_verifier.as_ref().unwrap(),
        s.privacy.pbkdf2_iterations.unwrap(),
    )
    .unwrap()
}
fn add_item(
    db: &Database,
    disk: &Path,
    key: &[u8; 32],
    name: &str,
    size: usize,
    enc: bool,
) -> (uuid::Uuid, PathBuf) {
    let id = uuid::Uuid::new_v4();
    let vp = disk.join(format!(
        "ca_{}.{}",
        &id.to_string()[..8],
        if enc { "cachyvault" } else { "dat" }
    ));
    if enc {
        let p = disk.join("tmp_plain");
        std::fs::write(&p, vec![5u8; size]).unwrap();
        encrypt_file_streaming(&p, &vp, key, false, &[0u8; 16]).unwrap();
        std::fs::remove_file(&p).unwrap();
    } else {
        std::fs::write(&vp, vec![5u8; size]).unwrap();
    }
    let (n, c) = encrypt_metadata(
        key,
        &VaultMetadata {
            original_filename: name.into(),
        },
    )
    .unwrap();
    db.insert_vault_item(&VaultRecord {
        id,
        vault_path: vp.clone(),
        dest_dir: disk.into(),
        size_bytes: size as u64,
        content_encrypted: enc,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex: n,
        meta_cipher_hex: c,
        created_at: 0,
    })
    .unwrap();
    (id, vp)
}
async fn setup(e: &Env, name: &str, enc: bool) -> (Arc<DownloadEngine>, uuid::Uuid, PathBuf) {
    let eng = DownloadEngine::new(&e.paths).unwrap();
    eng.set_privacy_mode(PrivacyMode::VaultEncrypted, "old".into(), false)
        .await
        .unwrap();
    let k = key_of(&eng.get_settings().await, "old");
    let db = Database::open(&e.paths.db_path).unwrap();
    let (id, vp) = add_item(&db, &e.disk, &k, name, 200_000, enc);
    (eng, id, vp)
}

/// commit done, renames not done
fn commit_without_rename(e: &Env, s: &Settings, vp: &Path) {
    let old = key_of(s, "old");
    let (salt, ver, new) = init_master_passphrase("new").unwrap();
    let mut s2 = s.clone();
    s2.privacy.master_salt = Some(salt);
    s2.privacy.master_verifier = Some(ver);
    let re = vp.with_extension("cachyvault.reenc");
    reencrypt_file_streaming(vp, &re, &old, &new).unwrap();
    let db = Database::open(&e.paths.db_path).unwrap();
    let mut it = db.list_vault_items().unwrap().remove(0);
    let (n, c) = encrypt_metadata(
        &new,
        &VaultMetadata {
            original_filename: "x.bin".into(),
        },
    )
    .unwrap();
    it.nonce_hex = n;
    it.meta_cipher_hex = c;
    db.commit_master_rotation(&s2, &[it], &[(re, vp.to_path_buf())])
        .unwrap();
}

/// Recovery deferred (disk offline at boot), disk comes back while daemon runs, user rotates again.
#[tokio::test]
async fn second_rotation_with_pending_rename() {
    let e = env();
    let (eng, id, vp) = setup(&e, "x.bin", true).await;
    commit_without_rename(&e, &eng.get_settings().await, &vp);
    let away = e.base.join("unplugged");
    std::fs::rename(&e.disk, &away).unwrap();
    let eng2 = DownloadEngine::new(&e.paths).unwrap();
    let _ = std::fs::remove_dir_all(&e.disk);
    std::fs::rename(&away, &e.disk).unwrap();
    let re = vp.with_extension("cachyvault.reenc");
    println!("reenc before: {}", re.exists());
    let r = eng2
        .change_master_passphrase("new".into(), "third".into())
        .await;
    println!("2nd rotation: {r:?}; reenc after: {}", re.exists());
    drop(eng2);
    let pw = if r.is_ok() { "third" } else { "new" };
    let eng3 = DownloadEngine::new(&e.paths).unwrap();
    eng3.unlock_vault_item(id, Some(pw.into()))
        .await
        .expect("LOST after 2nd rotation");
}

/// Old passphrase unlock in flight while rotation commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unlock_session_racing_rotation() {
    let e = env();
    let (eng, _, _) = setup(&e, "x.bin", true).await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (e2, s2) = (eng.clone(), stop.clone());
    let h = tokio::spawn(async move {
        while !s2.load(std::sync::atomic::Ordering::SeqCst) {
            if e2.unlock_privacy_session("old".into()).await.is_err() {
                break;
            }
        }
    });
    eng.change_master_passphrase("old".into(), "new".into())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = h.await;
    let v = eng.list_vault().await.unwrap();
    println!(
        "unlocked={} name={:?}",
        eng.is_privacy_unlocked().await,
        v[0].decrypted_name
    );
    assert!(
        v[0].decrypted_name.is_some(),
        "session holds OLD key after rotation: new items would be lost"
    );
}

/// Dedicated password survives daemon restart?
#[tokio::test]
async fn dedicated_password_after_restart() {
    let e = env();
    let eng = DownloadEngine::new(&e.paths).unwrap();
    eng.set_privacy_mode(PrivacyMode::VaultEncrypted, "old".into(), false)
        .await
        .unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            tokio::spawn(async move {
                let mut b = vec![0u8; 4096];
                let _ = s.read(&mut b).await;
                let _ = s
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                if !b.starts_with(b"HEAD") {
                    let _ = s.write_all(&[1u8; 1000]).await;
                }
            });
        }
    });
    let id = eng
        .add_download(AddDownloadParams {
            url: format!("http://{addr}/s.bin"),
            filename: Some("s.bin".into()),
            dest_dir: Some(e.disk.clone()),
            headers: Default::default(),
            start_immediately: false,
            probe: None,
            confirmation_id: None,
            kind: DownloadKind::Http,
            media_options: None,
            expected_checksum: None,
            file_password: Some("dedicated".into()),
            privacy: None,
        })
        .await
        .unwrap();
    let eng2 = DownloadEngine::new(&e.paths).unwrap();
    eng2.unlock_privacy_session("old".into()).await.unwrap();
    eng2.resume(id).await.unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let v = eng2.list_vault().await.unwrap();
    println!(
        "items={} uses_file_password={:?}",
        v.len(),
        v.first().map(|i| i.uses_file_password)
    );
    assert!(
        v.is_empty() || v[0].uses_file_password,
        "dedicated password silently replaced by Master"
    );
    assert!(eng2.snapshots().await[0].file_password_missing);

    eng2.set_file_password(id, "dedicated".into())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let v = eng2.list_vault().await.unwrap();
    assert!(v.len() == 1 && v[0].uses_file_password);
    eng2.unlock_vault_item(v[0].id, Some("dedicated".into()))
        .await
        .expect("must open with the dedicated password");
}

/// Download completing while the Master is being changed (scenario 3).
#[tokio::test]
async fn download_finishing_during_rotation() {
    let e = env();
    let eng = DownloadEngine::new(&e.paths).unwrap();
    eng.set_privacy_mode(PrivacyMode::VaultEncrypted, "old".into(), false)
        .await
        .unwrap();
    // The stub server answers only once: no checksum lookup here
    let mut settings = eng.get_settings().await;
    settings.auto_verify_checksum = false;
    eng.update_settings(settings).await.unwrap();
    let k = key_of(&eng.get_settings().await, "old");
    {
        let db = Database::open(&e.paths.db_path).unwrap();
        add_item(&db, &e.disk, &k, "big.bin", 1_200_000_000, true);
    }
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let go = Arc::new(tokio::sync::Notify::new());
    let g2 = go.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let g = g2.clone();
            tokio::spawn(async move {
                let mut b = vec![0u8; 4096];
                let _ = s.read(&mut b).await;
                let _ = s
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                if !b.starts_with(b"HEAD") {
                    let _ = s.write_all(&[1u8; 500]).await;
                    g.notified().await;
                    let _ = s.write_all(&[1u8; 500]).await;
                }
            });
        }
    });
    let probe = ProbeResult {
        url: format!("http://{addr}/s.bin"),
        final_url: format!("http://{addr}/s.bin"),
        filename: "s.bin".into(),
        total_size: Some(1000),
        supports_ranges: false,
        etag: None,
        last_modified: None,
        content_type: None,
        mirrors: Vec::new(),
        checksum: None,
    };
    eng.add_download(AddDownloadParams {
        url: probe.url.clone(),
        filename: Some("s.bin".into()),
        dest_dir: Some(e.disk.clone()),
        headers: Default::default(),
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
    .unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    let en = eng.clone();
    let h = tokio::spawn(async move {
        en.change_master_passphrase("old".into(), "new".into())
            .await
    });
    loop {
        if std::fs::read_dir(&e.disk)
            .unwrap()
            .any(|f| f.unwrap().path().to_string_lossy().ends_with(".reenc"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    go.notify_one();
    let r = h.await.unwrap();
    println!("rotation: {r:?}");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let items = eng.list_vault().await.unwrap();
    println!(
        "items: {:?}",
        items
            .iter()
            .map(|i| (&i.vault_filename, &i.decrypted_name))
            .collect::<Vec<_>>()
    );
    let bad = items.iter().filter(|i| i.decrypted_name.is_none()).count();
    let n = items.len();
    let _ = std::fs::remove_dir_all(&e.base);
    assert_eq!(n, 2, "test setup");
    assert_eq!(bad, 0, "LOST: item saved with the old key during rotation");
}

/// Settings changed while the Master is being rotated must survive, and vice versa.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settings_saved_during_rotation() {
    let e = env();
    let (eng, id, _) = setup(&e, "x.bin", true).await;
    let stale = eng.get_settings().await;
    let en = eng.clone();
    let h = tokio::spawn(async move {
        en.change_master_passphrase("old".into(), "new".into())
            .await
    });
    for n in 0..200u64 {
        let mut s = stale.clone();
        s.speed_limit_bps = Some(1_000_000 + n);
        eng.update_settings(s).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    h.await.unwrap().unwrap();
    assert_eq!(
        eng.get_settings().await.speed_limit_bps,
        Some(1_000_199),
        "settings lost"
    );
    drop(eng);
    let eng2 = DownloadEngine::new(&e.paths).unwrap();
    eng2.unlock_vault_item(id, Some("new".into()))
        .await
        .expect("new Master must be the persisted one");
}

/// A rename still pending on an unreachable disk blocks a new rotation instead of losing data.
#[tokio::test]
async fn rotation_refused_while_rename_pending_offline() {
    let e = env();
    let (eng, id, vp) = setup(&e, "x.bin", true).await;
    commit_without_rename(&e, &eng.get_settings().await, &vp);
    let away = e.base.join("unplugged");
    std::fs::rename(&e.disk, &away).unwrap();
    let eng2 = DownloadEngine::new(&e.paths).unwrap();
    assert!(
        eng2.change_master_passphrase("new".into(), "third".into())
            .await
            .is_err()
    );
    let _ = std::fs::remove_dir_all(&e.disk);
    std::fs::rename(&away, &e.disk).unwrap();
    eng2.unlock_vault_item(id, Some("new".into()))
        .await
        .expect("reconnecting the disk must be enough, without a restart");
}

/// Finalization fails (session locked), the user unlocks and retries: no HTTP 416, no data loss.
#[tokio::test]
async fn retry_after_locked_session() {
    let e = env();
    let eng = DownloadEngine::new(&e.paths).unwrap();
    eng.set_privacy_mode(PrivacyMode::VaultEncrypted, "old".into(), false)
        .await
        .unwrap();
    eng.lock_privacy_session().await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            tokio::spawn(async move {
                let mut b = vec![0u8; 4096];
                let n = s.read(&mut b).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&b[..n]).to_lowercase();
                if req.contains("range: bytes=1000-") {
                    let _ = s
                        .write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                }
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Disposition: attachment; filename=\"s.bin\"\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n").await;
                if !req.starts_with("head") {
                    let _ = s.write_all(&[1u8; 1000]).await;
                }
            });
        }
    });
    let id = eng
        .add_download(AddDownloadParams {
            url: format!("http://{addr}/s.bin"),
            filename: Some("s.bin".into()),
            dest_dir: Some(e.disk.clone()),
            headers: Default::default(),
            start_immediately: true,
            probe: None,
            confirmation_id: None,
            kind: DownloadKind::Http,
            media_options: None,
            expected_checksum: None,
            file_password: None,
            privacy: None,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(eng.snapshots().await[0].status, DownloadStatus::Error);
    eng.unlock_privacy_session("old".into()).await.unwrap();
    eng.resume(id).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        eng.snapshots().await.is_empty(),
        "{:?}",
        eng.snapshots().await
    );
    assert_eq!(eng.list_vault().await.unwrap().len(), 1);
}

/// Files moved by the user are found again, all together, and restored where they are.
#[tokio::test]
async fn moved_vault_files_are_located() {
    let e = env();
    let (eng, first, first_path) = setup(&e, "first.bin", true).await;
    let key = key_of(&eng.get_settings().await, "old");
    let db = Database::open(&e.paths.db_path).unwrap();
    let (second, second_path) = add_item(&db, &e.disk, &key, "second.bin", 70_000, true);
    let (plain, plain_path) = add_item(&db, &e.disk, &key, "plain.bin", 300, false);

    let away = e.base.join("away");
    std::fs::create_dir_all(&away).unwrap();
    let away = away.canonicalize().unwrap();
    let renamed = away.join("renamed.cachyvault");
    std::fs::rename(&first_path, &renamed).unwrap();
    for p in [&second_path, &plain_path] {
        std::fs::rename(p, away.join(p.file_name().unwrap())).unwrap();
    }
    assert!(eng.list_vault().await.unwrap().iter().all(|i| i.is_missing));
    let error = eng.unlock_vault_item(first, None).await.unwrap_err();
    assert!(error.to_string().contains("Locate file"), "{error}");

    // Other files are refused, even if they are in the Vault format
    std::fs::write(away.join("other"), "x").unwrap();
    let second_moved = away.join(second_path.file_name().unwrap());
    for wrong in [away.join("other"), second_moved] {
        assert!(eng.locate_vault_item(first, &wrong).await.is_err());
    }
    assert_eq!(eng.locate_vault_item(first, &renamed).await.unwrap(), 3);
    assert!(!eng.list_vault().await.unwrap().iter().any(|i| i.is_missing));

    for (id, name, size) in [
        (first, "first.bin", 200_000),
        (second, "second.bin", 70_000),
        (plain, "plain.bin", 300),
    ] {
        let path = eng.unlock_vault_item(id, None).await.unwrap();
        assert_eq!(path, away.join(name));
        assert_eq!(std::fs::read(&path).unwrap(), vec![5u8; size]);
    }
}
