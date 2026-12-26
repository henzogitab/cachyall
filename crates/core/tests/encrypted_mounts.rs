//! Downloads into an encrypted FUSE folder that gets locked half-way. Needs `gocryptfs` and
//! `/dev/fuse`; where they are missing the tests are skipped.
use catchyall_core::*;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SIZE: usize = 6_000_000;
const NAME: &str = "secret.bin";

fn content() -> Vec<u8> {
    (0..SIZE).map(|i| (i * 7 + i / 4096) as u8).collect()
}

/// The slowest path to get right: MD5 is computed by another program.
fn md5() -> String {
    let file = std::env::temp_dir().join(format!("catchyall-md5-{}", uuid::Uuid::new_v4()));
    std::fs::write(&file, content()).unwrap();
    let out = Command::new("md5sum").arg(&file).output().unwrap();
    let _ = std::fs::remove_file(&file);
    String::from_utf8_lossy(&out.stdout)[..32].to_string()
}

fn run(cmd: &mut Command) -> bool {
    cmd.stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

struct Vault {
    base: PathBuf,
    mount: PathBuf,
}

impl Vault {
    fn new() -> Option<Self> {
        let base = std::env::temp_dir().join(format!("catchyall-fuse-{}", uuid::Uuid::new_v4()));
        let v = Self {
            mount: base.join("Vault"),
            base,
        };
        std::fs::create_dir_all(v.base.join("cipher")).unwrap();
        std::fs::create_dir_all(&v.mount).unwrap();
        std::fs::write(v.base.join("pw"), "pw").unwrap();
        let ok = Path::new("/dev/fuse").exists()
            && run(Command::new("gocryptfs")
                .args(["-q", "-init", "-scryptn", "10", "-passfile"])
                .arg(v.base.join("pw"))
                .arg(v.base.join("cipher")))
            && v.open();
        if !ok {
            eprintln!("skipped: gocryptfs or FUSE not available");
        }
        ok.then_some(v)
    }

    fn open(&self) -> bool {
        run(Command::new("gocryptfs")
            .args(["-q", "-passfile"])
            .arg(self.base.join("pw"))
            .arg(self.base.join("cipher"))
            .arg(&self.mount))
    }

    fn lock(&self) -> bool {
        run(Command::new("fusermount3").arg("-u").arg(&self.mount))
    }

    fn force_lock(&self) {
        run(Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(&self.mount));
    }

    /// The program behind the vault dies, as in a crash.
    fn kill(&self) {
        run(Command::new("pkill")
            .args(["-9", "-f"])
            .arg(self.base.join("cipher")));
    }

    fn paths(&self) -> AppPaths {
        let home = self.base.join("home");
        AppPaths {
            data_dir: home.clone(),
            default_partials_dir: home.join("partials"),
            db_path: home.join("state.db"),
            socket_path: home.join("t.sock"),
            default_download_dir: home.join("dl"),
            default_video_dir: home.join("dl"),
            default_audio_dir: home.join("dl"),
            default_document_dir: home.join("dl"),
        }
    }

    /// Nothing may exist outside the vault: neither in the bare mount point nor among partials.
    fn assert_no_leak(&self) {
        assert!(!catchyall_core::mounts::is_open(&self.mount));
        let left: Vec<_> = std::fs::read_dir(&self.mount)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert!(left.is_empty(), "written on the plain disk: {left:?}");
        let partials: Vec<_> = std::fs::read_dir(self.base.join("home/partials"))
            .unwrap()
            .collect();
        assert!(partials.is_empty(), "plaintext partial: {partials:?}");
    }
}

impl Drop for Vault {
    fn drop(&mut self) {
        self.force_lock();
        self.kill();
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

/// Slow server (about 2 MB/s) with Range support. Returns its URL and the bytes it has sent.
async fn server() -> (String, Arc<AtomicUsize>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/{NAME}", l.local_addr().unwrap());
    let sent = Arc::new(AtomicUsize::new(0));
    let counter = sent.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let counter = counter.clone();
            tokio::spawn(async move {
                let mut b = vec![0u8; 4096];
                let n = s.read(&mut b).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&b[..n]).to_lowercase();
                let start = req
                    .split("range: bytes=")
                    .nth(1)
                    .and_then(|r| r.split('-').next())
                    .and_then(|r| r.parse::<usize>().ok());
                let data = content();
                let from = start.unwrap_or(0);
                let head = match start {
                    Some(a) => format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{}/{SIZE}\r\n",
                        SIZE - 1
                    ),
                    None => "HTTP/1.1 200 OK\r\n".into(),
                };
                let head = format!(
                    "{head}Accept-Ranges: bytes\r\nETag: \"v1\"\r\nContent-Disposition: attachment; filename=\"{NAME}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    SIZE - from
                );
                let _ = s.write_all(head.as_bytes()).await;
                if req.starts_with("head") {
                    return;
                }
                for part in data[from..].chunks(100_000) {
                    if s.write_all(part).await.is_err() {
                        return;
                    }
                    counter.fetch_add(part.len(), Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
        }
    });
    (url, sent)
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
        expected_checksum: Some(md5()),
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
    for _ in 0..80 {
        if e.snapshots().await.is_empty() {
            return;
        }
        secs(0.25).await;
    }
    panic!("not completed: {:?}", e.snapshots().await);
}

fn assert_complete(v: &Vault, dest: &Path) {
    assert!(
        std::fs::read(dest.join(NAME)).unwrap() == content(),
        "content differs"
    );
    assert!(
        !v.mount
            .join(catchyall_core::mounts::PARTIALS_DIR_NAME)
            .exists(),
        "hidden folder left behind"
    );
}

async fn status(e: &Arc<DownloadEngine>) -> DownloadStatus {
    e.snapshots().await[0].status
}

#[derive(Clone, Copy, PartialEq)]
enum Close {
    Forced,
    Crash,
    Released,
}

async fn interrupted(how: Close) {
    let Some(v) = Vault::new() else { return };
    let e = DownloadEngine::new(&v.paths()).unwrap();
    let (url, sent) = server().await;
    let dest = v.mount.join("film");
    add(&e, &url, &dest).await;
    secs(2.6).await;
    assert_eq!(status(&e).await, DownloadStatus::Downloading);
    assert!(!v.lock(), "a normal lock must be refused while downloading");

    match how {
        Close::Forced => v.force_lock(),
        Close::Crash => {
            v.kill();
            secs(1.0).await;
            v.force_lock();
        }
        Close::Released => {
            e.release_vault(&v.mount).await.unwrap();
            secs(1.0).await;
            assert_eq!(status(&e).await, DownloadStatus::WaitingVault);
            assert!(v.lock(), "after a release the normal lock must work");
        }
    }
    secs(1.5).await;
    assert_eq!(status(&e).await, DownloadStatus::WaitingVault);
    v.assert_no_leak();
    let before = sent.load(Ordering::SeqCst);

    assert!(v.open());
    wait_done(&e).await;
    assert_complete(&v, &dest);
    let resumed = sent.load(Ordering::SeqCst) - before;
    assert!(resumed < SIZE * 9 / 10, "started over: {resumed} bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn forced_lock_pauses_and_resumes() {
    interrupted(Close::Forced).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn vault_program_crash_pauses_and_resumes() {
    interrupted(Close::Crash).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn release_then_normal_lock_pauses_and_resumes() {
    interrupted(Close::Released).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn quick_relock_and_daemon_restart() {
    let Some(v) = Vault::new() else { return };
    let (url, _) = server().await;
    let dest = v.mount.join("film");
    {
        let e = DownloadEngine::new(&v.paths()).unwrap();
        add(&e, &url, &dest).await;
        for _ in 0..3 {
            secs(0.7).await;
            v.force_lock();
            secs(0.1).await;
            assert!(v.open());
        }
        secs(0.5).await;
        v.force_lock();
        secs(1.0).await;
        e.shutdown().await;
    }
    v.assert_no_leak();
    // Restarted with the vault still locked, then opened
    let e = DownloadEngine::new(&v.paths()).unwrap();
    secs(1.0).await;
    assert_eq!(status(&e).await, DownloadStatus::WaitingVault);
    v.assert_no_leak();
    assert!(v.open());
    wait_done(&e).await;
    assert_complete(&v, &dest);
}

#[tokio::test(flavor = "multi_thread")]
async fn added_or_cancelled_while_locked() {
    let Some(v) = Vault::new() else { return };
    let e = DownloadEngine::new(&v.paths()).unwrap();
    let (url, _) = server().await;
    let dest = v.mount.join("film");

    // Cancelled while locked: the partial file goes away as soon as the vault is opened
    let id = add(&e, &url, &dest).await;
    secs(1.0).await;
    v.force_lock();
    secs(1.0).await;
    e.cancel(id).await.unwrap();
    assert!(v.open());
    secs(1.0).await;
    assert!(!v.mount.join(".catchyall-partials").exists());

    // Added while locked: the folder is known, so it waits instead of using the plain disk
    assert!(v.lock());
    let link = v.base.join("link");
    std::os::unix::fs::symlink(&v.mount, &link).unwrap();
    add(&e, &url, &link.join("film")).await;
    secs(1.0).await;
    assert_eq!(status(&e).await, DownloadStatus::WaitingVault);
    v.assert_no_leak();
    assert!(v.open());
    wait_done(&e).await;
    assert_complete(&v, &dest);
}
