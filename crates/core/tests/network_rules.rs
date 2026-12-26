//! "Only with a VPN" and "not on metered connections". The loopback interface plays the VPN.
use catchyall_core::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn server() -> (String, Arc<AtomicUsize>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/f.dat", l.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = connections.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut b = vec![0u8; 4096];
                let _ = s.read(&mut b).await;
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n")
                    .await;
                if !b.starts_with(b"HEAD") {
                    let _ = s.write_all(b"hello").await;
                }
            });
        }
    });
    (url, connections)
}

async fn settle() {
    tokio::time::sleep(Duration::from_millis(1200)).await;
}

#[tokio::test]
async fn nothing_leaves_until_the_rules_allow_it() {
    let base = std::env::temp_dir().join(format!("catchyall-net-{}", uuid::Uuid::new_v4()));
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
    let (url, connections) = server().await;
    let add = || {
        engine.add_download(AddDownloadParams {
            url: url.clone(),
            filename: Some("f.dat".into()),
            dest_dir: Some(dl.clone()),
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
    };
    let waiting = |s: Vec<DownloadSnapshot>| {
        s.len() == 1
            && s[0].status == DownloadStatus::WaitingNetwork
            && s[0].error_message.is_some()
    };

    // VPN required but down: no connection at all, not even to look at the link
    let mut s = engine.get_settings().await;
    s.vpn_only = true;
    s.vpn_interface = Some("catchyall-test0".into());
    engine.update_settings(s.clone()).await.unwrap();
    add().await.unwrap();
    settle().await;
    assert!(waiting(engine.snapshots().await));
    assert!(engine.probe_url(&url, &Default::default()).await.is_err());
    assert_eq!(connections.load(Ordering::SeqCst), 0);

    // The VPN comes up: the download starts by itself
    s.vpn_interface = Some("lo".into());
    engine.update_settings(s.clone()).await.unwrap();
    settle().await;
    assert!(engine.snapshots().await.is_empty());
    assert_eq!(std::fs::read(dl.join("f.dat")).unwrap(), b"hello");

    // A proxy on this computer would hide where the traffic goes
    s.proxy_url = Some("http://127.0.0.1:9".into());
    engine.update_settings(s.clone()).await.unwrap();
    assert!(engine.probe_url(&url, &Default::default()).await.is_err());

    // Metered connection
    s.proxy_url = None;
    s.vpn_only = false;
    s.pause_on_metered = true;
    engine.update_settings(s).await.unwrap();
    engine.set_metered(true);
    settle().await;
    let before = connections.load(Ordering::SeqCst);
    add().await.unwrap();
    settle().await;
    assert!(waiting(engine.snapshots().await));
    assert_eq!(connections.load(Ordering::SeqCst), before);
    engine.set_metered(false);
    settle().await;
    assert!(engine.snapshots().await.is_empty());
    let _ = std::fs::remove_dir_all(&base);
}
