//! Whole galleries. A stub `gallery-dl` is put in PATH, so this file must contain a single test.
use catchyall_core::*;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Behaves like the real one: relative paths, `# ` for files already there, messages on stderr.
const STUB: &str = r##"#!/bin/bash
echo "$@" >> "DATA/args"
for a in "$@"; do [ "$a" = "--get-urls" ] && { cat "DATA/feed"; exit; }; done
mkdir -p tumblr/name
for i in 1 2 3 4 5 6; do
  f=./tumblr/name/$i.jpg
  if [ -f $f ]; then echo "# $f"; continue; fi
  sleep 0.4
  if [ $i = 4 ] && [ ! -f "DATA/ok" ]; then
    echo "[tumblr][info] Waiting for 1 minutes until 23:59:58 (rate limit)" >&2; sleep 60
  fi
  echo immagine > $f; echo $f
done
[ -f "DATA/fail" ] && { mv "DATA/fail" "DATA/failed"; echo "[tumblr][error] A file is missing" >&2; exit 4; }
exit 0
"##;

async fn wait_for(
    eng: &Arc<DownloadEngine>,
    what: impl Fn(Option<&DownloadSnapshot>) -> bool,
) -> Option<DownloadSnapshot> {
    for _ in 0..150 {
        let list = eng.snapshots().await;
        if what(list.first()) {
            return list.into_iter().next();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("too slow: {:?}", eng.snapshots().await);
}

#[test]
fn galleries_stop_resume_and_are_followed() {
    let base = std::env::temp_dir().join(format!("catchyall-gallery-{}", uuid::Uuid::new_v4()));
    // The stub is confined too: this is a folder it can use
    let (bin, data) = (base.join("bin"), base.join("media-cache"));
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&data).unwrap();
    let stub = bin.join("gallery-dl");
    std::fs::write(&stub, STUB.replace("DATA", data.to_str().unwrap())).unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    // SAFETY: single test in this binary and no other thread is running yet.
    unsafe { std::env::set_var("PATH", path) };

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let dl = base.join("dl");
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
        let eng = DownloadEngine::new(&paths).unwrap();
        let options = MediaOptions {
            mode: MediaMode::Gallery,
            originals_only: true,
            ..Default::default()
        };
        let add = |dest: &Path| AddDownloadParams {
            url: "https://name.tumblr.com/".into(),
            filename: Some("name".into()),
            dest_dir: Some(dest.into()),
            headers: Default::default(),
            start_immediately: true,
            probe: None,
            confirmation_id: None,
            kind: DownloadKind::Media,
            media_options: Some(options.clone()),
            expected_checksum: None,
            file_password: None,
            privacy: None,
        };

        // Three files, then the site asks to wait: the user is told, and can stop
        let id = eng.add_download(add(&dl)).await.unwrap();
        let d = wait_for(&eng, |d| d.is_some_and(|d| d.error_message.is_some())).await;
        let d = d.unwrap();
        assert_eq!((d.files, d.status), (Some(3), DownloadStatus::Downloading));
        assert!(d.error_message.unwrap().contains("23:59:58"));
        eng.pause(id).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(eng.snapshots().await[0].status, DownloadStatus::Paused);

        // Resumed, it only downloads the others; an error at the end is not hidden
        std::fs::write(data.join("ok"), "").unwrap();
        std::fs::write(data.join("fail"), "").unwrap();
        eng.resume(id).await.unwrap();
        let failed =
            |d: Option<&DownloadSnapshot>| d.is_some_and(|d| d.status == DownloadStatus::Error);
        let d = wait_for(&eng, failed).await.unwrap();
        assert_eq!(d.files, Some(6));
        assert!(d.error_message.unwrap().starts_with("A file is missing"));

        let mut events = eng.subscribe();
        eng.resume(id).await.unwrap();
        wait_for(&eng, |d| d.is_none()).await;
        let done = loop {
            if let DaemonEvent::DownloadCompleted {
                filename,
                dest_path,
                ..
            } = events.recv().await.unwrap()
            {
                break (filename, dest_path);
            }
        };
        assert_eq!(
            done,
            ("name (6 files)".into(), dl.join("tumblr/name/1.jpg"))
        );
        let args = std::fs::read_to_string(data.join("args")).unwrap();
        assert!(args.contains("extractor.tumblr.reblogs=false"));

        // Followed: nothing old, then only the new image
        let feed = |n: &[u32]| {
            let lines: String = n
                .iter()
                .map(|i| {
                    format!(
                        "http://127.0.0.1:9/{i}.jpg?token=x\n| http://127.0.0.1:9/{i}_small.jpg\n"
                    )
                })
                .collect();
            std::fs::write(data.join("feed"), lines).unwrap();
        };
        feed(&[2, 1]);
        let f = eng
            .add_follow(NewFollow {
                url: "https://www.tumblr.com/name/123/title".into(),
                interval_minutes: 60,
                dest_dir: base.join("new"),
                media_options: Some(options.clone()),
                auto_download: false,
            })
            .await
            .unwrap();
        assert_eq!(
            (f.url.as_str(), f.title.as_str()),
            ("https://name.tumblr.com/", "name")
        );
        feed(&[3, 2, 1]);
        eng.check_follow_now(f.id).unwrap();
        let d = wait_for(&eng, |d| d.is_some()).await.unwrap();
        assert_eq!((d.filename.as_str(), d.kind), ("3.jpg", DownloadKind::Http));
        assert_eq!(eng.snapshots().await.len(), 1);
        eng.shutdown().await;
    });
    let _ = std::fs::remove_dir_all(base);
}
