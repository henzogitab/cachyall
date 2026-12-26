use anyhow::{Context, Result};
use catchyall_core::i18n::t;
use catchyall_core::tr;
use catchyall_core::{AppPaths, DaemonEvent, IpcRequest, IpcResponse};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

pub async fn send_request(socket_path: &Path, req: &IpcRequest) -> Result<IpcResponse> {
    let mut stream = UnixStream::connect(socket_path).await.with_context(|| {
        tr!(
            "Cannot connect to catchyalld at {}",
            "Impossibile collegarsi a catchyalld in {}",
            socket_path.display()
        )
    })?;

    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    stream.write_all(line.as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(stream);
    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).await?;

    let resp: IpcResponse =
        serde_json::from_str(resp_line.trim()).context("Invalid IPC response")?;
    Ok(resp)
}

pub fn ensure_daemon_running(paths: &AppPaths) -> Result<()> {
    if std::os::unix::net::UnixStream::connect(&paths.socket_path).is_ok() {
        return Ok(());
    }

    catchyall_core::renamed::move_old_data(paths)?;
    let daemon_bin = find_sibling_binary("catchyalld");
    let mut cmd = Command::new(&daemon_bin);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }

    cmd.spawn().with_context(|| {
        tr!(
            "Failed to start daemon {}",
            "Impossibile avviare il daemon {}",
            daemon_bin.display()
        )
    })?;

    for _ in 0..60 {
        if std::os::unix::net::UnixStream::connect(&paths.socket_path).is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    anyhow::bail!(t(
        "Timed out waiting for catchyalld to start",
        "catchyalld non si è avviato in tempo"
    ))
}

fn find_sibling_binary(name: &str) -> PathBuf {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let candidate = dir.join(name);
        if candidate.exists() {
            return candidate;
        }
    }
    PathBuf::from(name)
}

/// Opens a long-lived subscription stream to `catchyalld` and forwards `DaemonEvent`s into a channel.
pub async fn run_event_stream(
    socket_path: PathBuf,
    tx: tokio::sync::mpsc::UnboundedSender<DaemonEvent>,
) {
    loop {
        match UnixStream::connect(&socket_path).await {
            Ok(mut stream) => {
                let sub = format!(
                    "{}\n",
                    serde_json::to_string(&IpcRequest::Subscribe).unwrap()
                );
                if stream.write_all(sub.as_bytes()).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                let _ = stream.flush().await;

                let mut reader = BufReader::new(stream);
                let mut line = String::new();

                // First line is IpcResponse::Ok ("subscribed")
                if reader.read_line(&mut line).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }

                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
                            if let Ok(ev) = serde_json::from_str::<DaemonEvent>(line.trim()) {
                                let is_shutdown = matches!(ev, DaemonEvent::ShuttingDown);
                                if tx.send(ev).is_err() || is_shutdown {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}
