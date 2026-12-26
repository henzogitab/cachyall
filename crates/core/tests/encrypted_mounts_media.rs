//! Same as `encrypted_mounts.rs`, for yt-dlp downloads. A stub `yt-dlp` is put in PATH, so this file
//! must contain a single test.
use catchyall_core::*;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::time::Duration;

/// Creates new files by name during the whole run, like the real one with fragments.
const YTDLP: &str = r#"#!/bin/bash
[ "$1" = "--version" ] && { echo 2026.01.01; exit; }
while [ $# -gt 0 ]; do [ "$1" = "-o" ] && out="$2"; shift; done
base="${out%.%(ext)s}"
mkdir -p "$(dirname "$base")"
for i in $(seq 1 20); do echo fragment > "$base.f$i.part"; sleep 0.1; done
rm -f "$base".f*.part
head -c 5000 /dev/zero > "$base.mp4"
"#;

fn run(cmd: &mut Command) -> bool {
    cmd.stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[test]
fn media_download_survives_a_forced_lock() {
    let base = std::env::temp_dir().join(format!("catchyall-fusem-{}", uuid::Uuid::new_v4()));
    let (bin, cipher, mount) = (base.join("bin"), base.join("cipher"), base.join("Vault"));
    for d in [&bin, &cipher, &mount] {
        std::fs::create_dir_all(d).unwrap();
    }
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

    let pw = base.join("pw");
    std::fs::write(&pw, "pw").unwrap();
    let open = || {
        run(Command::new("gocryptfs")
            .args(["-q", "-passfile"])
            .args([&pw, &cipher, &mount]))
    };
    let init = run(Command::new("gocryptfs")
        .args(["-q", "-init", "-scryptn", "10", "-passfile"])
        .args([&pw, &cipher]));
    if !init || !open() {
        eprintln!("skipped: gocryptfs or FUSE not available");
        return;
    }
    let force_lock = || run(Command::new("fusermount3").args(["-u", "-z"]).arg(&mount));

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let home = base.join("home");
        let paths = AppPaths {
            data_dir: home.clone(),
            default_partials_dir: home.join("partials"),
            db_path: home.join("state.db"),
            socket_path: home.join("t.sock"),
            default_download_dir: home.join("dl"),
            default_video_dir: home.join("dl"),
            default_audio_dir: home.join("dl"),
            default_document_dir: home.join("dl"),
        };
        let eng = DownloadEngine::new(&paths).unwrap();
        eng.add_download(AddDownloadParams {
            url: "https://youtube.com/watch?v=x".into(),
            filename: Some("film.mp4".into()),
            dest_dir: Some(mount.join("film")),
            headers: Default::default(),
            start_immediately: true,
            probe: None,
            confirmation_id: None,
            kind: DownloadKind::Media,
            media_options: None,
            expected_checksum: None,
            file_password: None,
            privacy: None,
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(force_lock());
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            eng.snapshots().await[0].status,
            DownloadStatus::WaitingVault
        );
        let on_plain_disk: Vec<_> = std::fs::read_dir(&mount).unwrap().collect();
        assert!(on_plain_disk.is_empty(), "{on_plain_disk:?}");
        assert_eq!(std::fs::read_dir(home.join("partials")).unwrap().count(), 0);

        assert!(open());
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(
            eng.snapshots().await.is_empty(),
            "{:?}",
            eng.snapshots().await
        );
        assert_eq!(
            std::fs::read(mount.join("film/film.mp4")).unwrap().len(),
            5000
        );
        assert!(!mount.join(".catchyall-partials").exists());
    });
    force_lock();
    let _ = std::fs::remove_dir_all(&base);
}
