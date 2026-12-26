//! What a program confined like yt-dlp can and cannot do.
use catchyall_core::sandbox::{Sandbox, is_available};
use std::os::unix::net::UnixListener;
use std::process::Stdio;

#[tokio::test]
async fn only_the_work_folder_is_reachable() {
    if !is_available() {
        eprintln!("skipped: no Landlock in this kernel");
        return;
    }
    let base = std::env::temp_dir().join(format!("catchyall-sandbox-{}", uuid::Uuid::new_v4()));
    let (work, cache) = (base.join("work"), base.join("cache"));
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(base.join("documents")).unwrap();
    std::fs::write(base.join("documents/secret"), "secret").unwrap();
    std::fs::write(base.join("cookies"), "cookie-value").unwrap();
    std::os::unix::fs::symlink(base.join("documents/secret"), work.join("link")).unwrap();
    let _bus = UnixListener::bind(base.join("bus")).unwrap();
    let b = base.display();
    // Another program of the user, with a secret among its variables
    let mut other = std::process::Command::new("sleep")
        .arg("60")
        .env_clear()
        .env("TOKEN", "secret")
        .spawn()
        .unwrap();

    // Each line prints its name only if it succeeds. The second shell shows that the limits also
    // hold for programs started by the confined one.
    let script = format!(
        r#"
        cat {b}/documents/secret && echo READ_SECRET
        cat {b}/work/link && echo READ_LINK
        ls {b}/documents && echo LIST_SECRET
        echo x > {b}/documents/new && echo WRITE_OUTSIDE
        mv {b}/work/link {b}/documents/moved && echo MOVE_OUTSIDE
        bash -c 'cat {b}/documents/secret' && echo READ_FROM_CHILD
        kill -0 {pid} && echo SIGNAL_OTHER
        grep -q secret /proc/{pid}/environ && echo READ_OTHER
        python3 -c 'import socket; socket.socket(socket.AF_UNIX).connect("{b}/bus")' && echo LOCAL_SOCKET
        [ -n "$CARGO_MANIFEST_DIR" ] && echo ENVIRONMENT
        cat {b}/cookies > /dev/null && echo cookies >> {b}/cookies && echo ok_cookies
        echo x > a && mkdir d && mv a d/b && cat d/b && echo ok_work
        echo x > "$TMPDIR/x" && echo ok_tmp
        cat /etc/passwd > /dev/null && echo ok_system
        "#,
        pid = other.id()
    );
    let mut cmd = tokio::process::Command::new("bash");
    cmd.arg("-c")
        .arg(script)
        .current_dir(&work)
        .stdin(Stdio::null());
    Sandbox {
        cache_dir: &cache,
        work_dir: Some(&work),
        file: Some(&base.join("cookies")),
        readable: &[],
        writable: &[],
        cookies_browser: None,
    }
    .apply(&mut cmd)
    .unwrap();
    let out = cmd.output().await.unwrap();
    other.kill().unwrap();
    other.wait().unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    let mut lines: Vec<&str> = text.lines().filter(|l| *l != "x").collect();
    // On kernels before 6.12 signals are not restricted
    lines.retain(|l| *l != "SIGNAL_OTHER");
    assert_eq!(
        lines,
        ["ok_cookies", "ok_work", "ok_tmp", "ok_system"],
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = std::fs::remove_dir_all(base);
}
