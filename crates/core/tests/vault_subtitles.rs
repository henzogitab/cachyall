//! Separate subtitles must follow the video into the Vault. Uses stub `yt-dlp` / `ffmpeg` scripts,
//! so this file must contain a single test: it changes PATH for the whole process.
use catchyall_core::*;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

const YTDLP: &str = r#"#!/bin/bash
[ "$1" = "--version" ] && { echo 2026.01.01; exit; }
while [ $# -gt 0 ]; do [ "$1" = "-o" ] && out="$2"; shift; done
base="${out%.%(ext)s}"
head -c 5000 /dev/zero > "$base.mp4"
echo "subtitle" > "$base.it.srt"
"#;

#[test]
fn separate_subtitles_are_stored_in_vault() {
    let base = std::env::temp_dir().join(format!("catchyall-subs-{}", uuid::Uuid::new_v4()));
    let (bin, dl) = (base.join("bin"), base.join("dl"));
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&dl).unwrap();
    for (name, body) in [
        ("yt-dlp", YTDLP),
        ("ffmpeg", "#!/bin/bash\necho ffmpeg version 7\n"),
    ] {
        let p = bin.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    // SAFETY: single test in this binary and no other thread is running yet.
    unsafe { std::env::set_var("PATH", path) };

    tokio::runtime::Runtime::new().unwrap().block_on(async {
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
        eng.set_privacy_mode(PrivacyMode::VaultEncrypted, "master".into(), false)
            .await
            .unwrap();
        eng.add_download(AddDownloadParams {
            url: "https://youtube.com/watch?v=x".into(),
            filename: Some("film.mp4".into()),
            dest_dir: Some(dl.clone()),
            headers: Default::default(),
            start_immediately: true,
            probe: None,
            confirmation_id: None,
            kind: DownloadKind::Media,
            media_options: Some(MediaOptions {
                mode: MediaMode::VideoSubtitlesSeparate,
                format: "mp4".into(),
                ..Default::default()
            }),
            expected_checksum: None,
            file_password: Some("dedicated".into()),
            privacy: None,
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_secs(6)).await;

        let items = eng.list_vault().await.unwrap();
        assert_eq!(items.len(), 2, "video and subtitles must both be stored");
        for i in items {
            assert!(i.uses_file_password);
            eng.unlock_vault_item(i.id, Some("dedicated".into()))
                .await
                .unwrap();
        }
        assert_eq!(std::fs::read(dl.join("film.mp4")).unwrap().len(), 5000);
        assert_eq!(
            std::fs::read_to_string(dl.join("film.it.srt")).unwrap(),
            "subtitle\n"
        );
    });
    let _ = std::fs::remove_dir_all(&base);
}
