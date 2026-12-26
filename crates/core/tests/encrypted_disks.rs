//! Downloads into a VeraCrypt volume that is closed half-way, and on Btrfs. A plain ext4 image
//! stands for the volume: what matters is that the system shows it exactly as VeraCrypt does when
//! it works without the kernel. Needs to be root; elsewhere the tests are skipped.
use catchyall_core::*;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SIZE: usize = 12_000_000;
const NAME: &str = "secret.bin";

fn content() -> Vec<u8> {
    (0..SIZE).map(|i| (i * 7 + i / 4096) as u8).collect()
}

fn run(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

struct Disk {
    /// Holds the image, as the folder VeraCrypt makes for its control files.
    image_dir: PathBuf,
    base: PathBuf,
    mount: PathBuf,
    device: String,
}

impl Disk {
    fn new(image_dir: &str, fs: &str) -> Option<Self> {
        let id = uuid::Uuid::new_v4();
        let base = std::env::temp_dir().join(format!("catchyall-disk-{id}"));
        let image_dir = std::env::temp_dir().join(format!("{image_dir}{id}"));
        let mount = base.join("volume");
        std::fs::create_dir_all(&mount).unwrap();
        std::fs::create_dir_all(&image_dir).unwrap();
        let image = image_dir.join("volume");
        std::fs::File::create(&image)
            .unwrap()
            .set_len(200_000_000)
            .unwrap();
        let image = image.to_str().unwrap();
        run(&format!("mkfs.{fs}"), &["-q", image]);
        let device = run("losetup", &["-f", "--show", image]);
        let mut disk = Self {
            image_dir,
            base,
            mount,
            device: String::new(),
        };
        if let Some(device) = device {
            disk.device = device;
            if disk.open() {
                return Some(disk);
            }
        }
        eprintln!("skipped: loop devices or {fs} not available");
        None
    }

    fn open(&self) -> bool {
        run("mount", &[&self.device, self.mount.to_str().unwrap()]).is_some()
    }

    fn close(&self) -> bool {
        run("umount", &[self.mount.to_str().unwrap()]).is_some()
    }

    fn engine(&self) -> Arc<DownloadEngine> {
        let home = self.base.join("home");
        let dl = home.join("dl");
        DownloadEngine::new(&AppPaths {
            data_dir: home.clone(),
            default_partials_dir: home.join("partials"),
            db_path: home.join("state.db"),
            socket_path: home.join("t.sock"),
            default_download_dir: dl.clone(),
            default_video_dir: dl.clone(),
            default_audio_dir: dl.clone(),
            default_document_dir: dl,
        })
        .unwrap()
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        run("umount", &["-l", self.mount.to_str().unwrap()]);
        run("losetup", &["-d", &self.device]);
        let _ = std::fs::remove_dir_all(&self.base);
        let _ = std::fs::remove_dir_all(&self.image_dir);
    }
}

/// About 700 KB/s for each connection. Returns the address, the bytes sent and the requests.
async fn server() -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/{NAME}", l.local_addr().unwrap());
    let (sent, requests) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let counters = (sent.clone(), requests.clone());
    let data = Arc::new(content());
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let (sent, requests) = counters.clone();
            let data = data.clone();
            tokio::spawn(async move {
                let mut b = vec![0u8; 4096];
                let n = s.read(&mut b).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&b[..n]).to_lowercase();
                if !req.contains(&format!("/{NAME} ")) {
                    // Files with the checksum, looked for at the end
                    let _ = s
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                }
                let range = req
                    .split("range: bytes=")
                    .nth(1)
                    .and_then(|r| r.split("\r\n").next()?.split_once('-'))
                    .map(|(a, b)| (a.parse().unwrap(), b.parse().unwrap_or(SIZE - 1)));
                let (a, b) = range.unwrap_or((0, SIZE - 1));
                let status = match range {
                    Some(_) => {
                        format!("206 Partial Content\r\nContent-Range: bytes {a}-{b}/{SIZE}")
                    }
                    None => "200 OK".into(),
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nAccept-Ranges: bytes\r\nETag: \"v1\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    b + 1 - a
                );
                let _ = s.write_all(head.as_bytes()).await;
                if req.starts_with("head") {
                    return;
                }
                requests.fetch_add(1, Ordering::SeqCst);
                for part in data[a..=b].chunks(35_000) {
                    if s.write_all(part).await.is_err() {
                        return;
                    }
                    sent.fetch_add(part.len(), Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
        }
    });
    (url, sent, requests)
}

async fn add(e: &Arc<DownloadEngine>, url: &str, dest: &Path) -> uuid::Uuid {
    e.add_download(AddDownloadParams {
        url: url.into(),
        filename: Some(NAME.into()),
        dest_dir: Some(dest.into()),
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
    .unwrap()
}

async fn secs(s: f32) {
    tokio::time::sleep(Duration::from_secs_f32(s)).await;
}

async fn wait_done(e: &Arc<DownloadEngine>) {
    for _ in 0..120 {
        let list = e.snapshots().await;
        if list.is_empty() {
            return;
        }
        assert_ne!(list[0].status, DownloadStatus::Error, "{list:?}");
        secs(0.25).await;
    }
    panic!("not completed: {:?}", e.snapshots().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn volume_closed_and_reopened() {
    let Some(d) = Disk::new(".veracrypt_aux_mnt", "ext4") else {
        return;
    };
    let e = d.engine();
    let (url, sent, requests) = server().await;
    let dest = d.mount.join("film");
    add(&e, &url, &dest).await;
    secs(2.6).await;
    let s = &e.snapshots().await[0];
    assert_eq!(s.status, DownloadStatus::Downloading);
    assert_eq!(s.vault_mount.as_deref(), Some(d.mount.as_path()));
    assert!(requests.load(Ordering::SeqCst) > 2, "one connection only");
    let partials = d.base.join("home/partials");
    let is_empty = |p: &Path| std::fs::read_dir(p).unwrap().next().is_none();
    assert!(is_empty(&partials), "partial file on the plain disk");
    assert!(d.mount.join(mounts::PARTIALS_DIR_NAME).exists());
    assert!(!d.close(), "in use: the volume cannot be closed by mistake");

    // Released: it can be closed, and nothing is written in the folder below
    e.release_vault(&d.mount).await.unwrap();
    secs(1.0).await;
    assert!(d.close(), "still in use after the release");
    secs(1.0).await;
    assert_eq!(e.snapshots().await[0].status, DownloadStatus::WaitingVault);
    assert!(is_empty(&d.mount), "written on the plain disk");
    let before = sent.load(Ordering::SeqCst);

    // Opened again: it goes on by itself from where it was
    assert!(d.open());
    wait_done(&e).await;
    assert!(std::fs::read(dest.join(NAME)).unwrap() == content());
    assert!(!d.mount.join(mounts::PARTIALS_DIR_NAME).exists());
    let resumed = sent.load(Ordering::SeqCst) - before;
    assert!(resumed < SIZE / 2, "started over: {resumed} bytes");
    e.shutdown().await;
}

/// Closed by force, as VeraCrypt can do, while the connections are writing.
#[tokio::test(flavor = "multi_thread")]
async fn volume_closed_by_force() {
    let Some(d) = Disk::new(".veracrypt_aux_mnt", "ext4") else {
        return;
    };
    let e = d.engine();
    let (url, _, _) = server().await;
    let dest = d.mount.join("film");
    add(&e, &url, &dest).await;
    secs(1.5).await;
    let mount = d.mount.to_str().unwrap();
    assert!(run("umount", &["-l", mount]).is_some());
    secs(1.5).await;
    assert_eq!(e.snapshots().await[0].status, DownloadStatus::WaitingVault);
    let left = std::fs::read_dir(&d.mount).unwrap().count();
    assert_eq!(left, 0, "written on the plain disk");
    assert!(d.open());
    wait_done(&e).await;
    assert!(std::fs::read(dest.join(NAME)).unwrap() == content());
    e.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn plain_btrfs_disk() {
    let Some(d) = Disk::new("catchyall-btrfs-", "btrfs") else {
        return;
    };
    let e = d.engine();
    let (url, _, _) = server().await;
    let id = add(&e, &url, &d.mount.join("film")).await;
    secs(1.0).await;
    assert!(e.snapshots().await[0].vault_mount.is_none());

    // One connection from now on: the holes left by the others must still be filled
    e.pause(id).await.unwrap();
    secs(0.5).await;
    let mut settings = e.get_settings().await;
    settings.connections_per_download = 1;
    settings.auto_verify_checksum = false;
    e.update_settings(settings).await.unwrap();
    e.resume(id).await.unwrap();
    wait_done(&e).await;
    assert!(std::fs::read(d.mount.join("film").join(NAME)).unwrap() == content());
    e.shutdown().await;
}

/// An external disk pulled out during a download: it goes on, waits at the end, and is saved as
/// soon as the disk is back, without downloading anything again.
#[tokio::test(flavor = "multi_thread")]
async fn plain_disk_disconnected() {
    let Some(d) = Disk::new("catchyall-usb-", "ext4") else {
        return;
    };
    let e = d.engine();
    let (url, sent, _) = server().await;
    let dest = d.mount.join("film");
    add(&e, &url, &dest).await;
    secs(1.0).await;
    assert!(run("umount", &["-l", d.mount.to_str().unwrap()]).is_some());
    secs(1.0).await;
    let s = &e.snapshots().await[0];
    assert_eq!(s.status, DownloadStatus::Downloading);
    let note = s.error_message.as_deref().unwrap_or_default();
    assert!(note.contains("the download goes on"), "{note}");

    for _ in 0..60 {
        if e.snapshots().await[0].status != DownloadStatus::Downloading {
            break;
        }
        secs(0.25).await;
    }
    secs(1.0).await;
    assert_eq!(e.snapshots().await[0].status, DownloadStatus::WaitingDisk);
    let left = std::fs::read_dir(&d.mount).unwrap().count();
    assert_eq!(left, 0, "written on the disk below");
    let before = sent.load(Ordering::SeqCst);

    assert!(d.open());
    wait_done(&e).await;
    assert!(std::fs::read(dest.join(NAME)).unwrap() == content());
    assert_eq!(sent.load(Ordering::SeqCst), before, "downloaded again");

    // Not connected from the beginning
    add(&e, &url, Path::new("/run/media/nobody/missing/film")).await;
    secs(1.5).await;
    assert_eq!(e.snapshots().await[0].status, DownloadStatus::WaitingDisk);
    e.shutdown().await;
}
