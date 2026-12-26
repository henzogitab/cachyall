//! Files of some sites go to the Vault, the others stay in clear.
use catchyall_core::privacy::PrivacyRule;
use catchyall_core::*;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const BODY: &[u8] = &[7u8; 50_000];

async fn serve() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let is_head = buf[..n].starts_with(b"HEAD");
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    BODY.len()
                );
                let _ = s.write_all(head.as_bytes()).await;
                if !is_head {
                    let _ = s.write_all(BODY).await;
                }
            });
        }
    });
    address
}

fn file(server: &str, name: &str, page: &str, privacy: Option<PrivacyMode>) -> AddDownloadParams {
    AddDownloadParams {
        url: format!("{server}/{name}"),
        filename: Some(name.into()),
        dest_dir: None,
        headers: DownloadHeaders {
            referer: Some(page.into()),
            ..Default::default()
        },
        start_immediately: true,
        probe: None,
        confirmation_id: None,
        kind: DownloadKind::Http,
        media_options: None,
        expected_checksum: None,
        file_password: None,
        privacy,
    }
}

async fn wait(what: &str, check: impl AsyncFn() -> bool) {
    for _ in 0..200 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what}");
}

fn setup() -> (PathBuf, PathBuf, AppPaths, Arc<DownloadEngine>) {
    let base = std::env::temp_dir().join(format!("catchyall-rules-{}", uuid::Uuid::new_v4()));
    let dl = base.join("dl");
    std::fs::create_dir_all(&dl).unwrap();
    let paths = AppPaths {
        data_dir: base.clone(),
        default_partials_dir: base.join("partials"),
        db_path: base.join("state.db"),
        socket_path: base.join("t.sock"),
        default_download_dir: dl.clone(),
        default_video_dir: dl.clone(),
        default_audio_dir: dl.clone(),
        default_document_dir: dl.clone(),
    };
    let engine = DownloadEngine::new(&paths).unwrap();
    (base, dl, paths, engine)
}

async fn set_rule(engine: &DownloadEngine, site: &str, mode: PrivacyMode) {
    let mut settings = engine.get_settings().await;
    settings.categories.clear();
    settings.privacy_rules = vec![PrivacyRule {
        site: site.into(),
        mode,
    }];
    engine.update_settings(settings).await.unwrap();
}

#[tokio::test]
async fn only_the_files_of_a_site_go_to_the_vault() {
    let (base, dl, paths, engine) = setup();
    let server = serve().await;

    // The Vault needs a Master first
    set_rule(&engine, "secret.test", PrivacyMode::VaultEncrypted).await;
    assert!(engine.get_settings().await.privacy_rules.is_empty());
    let asked = file(
        &server,
        "x.bin",
        "https://a.test/",
        Some(PrivacyMode::VaultNames),
    );
    assert!(engine.add_download(asked).await.is_err());

    // A Master, with no mode for all the files
    engine
        .set_privacy_mode(PrivacyMode::Off, "master".into(), false)
        .await
        .unwrap();
    set_rule(&engine, "secret.test", PrivacyMode::VaultEncrypted).await;

    let secret = "https://www.secret.test/page";
    for f in [
        file(&server, "secret.bin", secret, None),
        file(&server, "plain.bin", "https://plain.test/", None),
        file(&server, "chosen.bin", secret, Some(PrivacyMode::Off)),
    ] {
        engine.add_download(f).await.unwrap();
    }
    wait("downloads not finished", async || {
        engine.snapshots().await.is_empty()
    })
    .await;
    assert_eq!(std::fs::read(dl.join("plain.bin")).unwrap(), BODY);
    assert_eq!(std::fs::read(dl.join("chosen.bin")).unwrap(), BODY);
    assert!(!dl.join("secret.bin").exists());
    let vault = db::Database::open(&paths.db_path).unwrap();
    let items = vault.list_vault_items().unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].content_encrypted);

    // With the Vault closed the file waits
    engine.lock_privacy_session().await;
    let id = engine
        .add_download(file(&server, "later.bin", secret, None))
        .await
        .unwrap();
    wait("must say that the Vault is closed", async || {
        let list = engine.snapshots().await;
        let error = list.iter().find(|d| d.id == id);
        error.is_some_and(|d| {
            d.error_message
                .as_ref()
                .is_some_and(|e| e.contains("Vault"))
        })
    })
    .await;
    assert!(!dl.join("later.bin").exists());
    engine
        .unlock_privacy_session("master".into())
        .await
        .unwrap();
    wait("must be saved when the Vault is opened", async || {
        vault.list_vault_items().unwrap().len() == 2
    })
    .await;
    assert!(!dl.join("later.bin").exists());
    std::fs::remove_dir_all(&base).unwrap();
}

#[tokio::test]
async fn the_choice_survives_a_restart() {
    let (base, _dl, paths, engine) = setup();
    let server = serve().await;
    set_rule(&engine, "127.0.0.1", PrivacyMode::Discreet).await;
    let mut paused = file(&server, "a.bin", "https://a.test/", None);
    paused.start_immediately = false;
    engine.add_download(paused).await.unwrap();
    // The rule applies to new downloads only
    set_rule(&engine, "127.0.0.1", PrivacyMode::Off).await;
    drop(engine);
    let engine = DownloadEngine::new(&paths).unwrap();
    assert_eq!(engine.snapshots().await[0].privacy, PrivacyMode::Discreet);
    std::fs::remove_dir_all(&base).unwrap();
}
