use anyhow::{Context, Result, anyhow};
use catchyall_core::config::validate_http_url;
use catchyall_core::db::Database;
use catchyall_core::i18n::{set_language, t};
use catchyall_core::tr;
use catchyall_core::{
    AppPaths, BrowserInterceptPayload, GrabRequest, GuiAction, IpcRequest, IpcResponse,
};
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Debug, Deserialize)]
struct NativeIncoming {
    action: String,
    payload: Option<BrowserInterceptPayload>,
    #[serde(default)]
    url: Option<String>,
    /// Links to analyse.
    #[serde(flatten)]
    grab: Option<GrabRequest>,
}

#[derive(Debug, Serialize)]
struct NativeOutgoing {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

const MAX_GRABBED_LINKS: usize = 1000;

fn main() {
    let res = run();
    let out = match res {
        Ok(msg) => NativeOutgoing {
            ok: true,
            message: msg,
        },
        Err(e) => NativeOutgoing {
            ok: false,
            message: Some(e.to_string()),
        },
    };
    let _ = write_native_message(&out);
}

fn run() -> Result<Option<String>> {
    let msg: NativeIncoming = read_native_message()?;
    let paths = AppPaths::discover();
    set_language(Database::saved_language(
        &catchyall_core::renamed::readable_db(&paths),
    ));

    match msg.action.as_str() {
        // The version tells the extension what it can ask for
        "ping" => Ok(Some(format!(
            "catchyall-host ready {}",
            env!("CARGO_PKG_VERSION")
        ))),
        "follow" => {
            let url = msg.url.ok_or_else(|| anyhow!("Missing url"))?;
            validate_http_url(&url)?;
            send_to_daemon(
                &paths,
                &IpcRequest::OpenInGui {
                    action: GuiAction::Follow { url },
                },
            )
        }
        "gallery" => {
            let url = msg.url.ok_or_else(|| anyhow!("Missing url"))?;
            validate_http_url(&url)?;
            send_to_daemon(
                &paths,
                &IpcRequest::OpenInGui {
                    action: GuiAction::Gallery { url },
                },
            )
        }
        "grab" => {
            let mut grab = msg.grab.unwrap_or_default();
            grab.urls.retain(|u| validate_http_url(u).is_ok());
            grab.urls.truncate(MAX_GRABBED_LINKS);
            if grab.urls.is_empty() {
                return Err(anyhow!(t("No valid links", "Nessun link valido")));
            }
            send_to_daemon(
                &paths,
                &IpcRequest::OpenInGui {
                    action: GuiAction::Grab(grab),
                },
            )
        }
        "intercept" => {
            let payload = msg
                .payload
                .ok_or_else(|| anyhow!("Missing payload for intercept action"))?;

            send_to_daemon(&paths, &IpcRequest::InterceptFromBrowser { payload })
        }
        other => Err(anyhow!("Unknown action: {other}")),
    }
}

/// Sends a request, opening CatchyAll (detached from the browser) if it is closed.
fn send_to_daemon(paths: &AppPaths, req: &IpcRequest) -> Result<Option<String>> {
    let stream = match UnixStream::connect(&paths.socket_path) {
        Ok(s) => s,
        Err(_) => {
            spawn_catchyall_detached()?;
            wait_for_socket(&paths.socket_path, Duration::from_secs(20))?
        }
    };
    match send_ipc_request(stream, req)? {
        // The daemon is running without an interface, for example to check the followed links
        IpcResponse::Ok { message } if message.as_deref() == Some("gui_closed") => {
            spawn_catchyall_detached()?;
            Ok(Some("sent".into()))
        }
        IpcResponse::Ok { message } => Ok(message),
        IpcResponse::Error { message } => Err(anyhow!(message)),
        _ => Ok(Some("sent".into())),
    }
}

fn read_native_message<T: for<'de> Deserialize<'de>>() -> Result<T> {
    let mut stdin = std::io::stdin().lock();
    let mut len_buf = [0u8; 4];
    stdin
        .read_exact(&mut len_buf)
        .context("Failed to read native message length")?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 10 * 1024 * 1024 {
        return Err(anyhow!("Invalid native message length: {len}"));
    }
    let mut buf = vec![0u8; len];
    stdin
        .read_exact(&mut buf)
        .context("Failed to read native message body")?;
    let val = serde_json::from_slice(&buf).context("Failed to parse native message JSON")?;
    Ok(val)
}

fn write_native_message<T: Serialize>(val: &T) -> Result<()> {
    let bytes = serde_json::to_vec(val)?;
    let len = (bytes.len() as u32).to_le_bytes();
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(&len)?;
    stdout.write_all(&bytes)?;
    stdout.flush()?;
    Ok(())
}

fn send_ipc_request(mut stream: UnixStream, req: &IpcRequest) -> Result<IpcResponse> {
    stream.set_read_timeout(Some(Duration::from_secs(40)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;

    let mut json = serde_json::to_string(req)?;
    json.push('\n');
    stream.write_all(json.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let resp: IpcResponse =
        serde_json::from_str(line.trim()).context("Invalid response from catchyalld")?;
    Ok(resp)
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

/// Spawns `catchyall` in a brand-new OS session (`setsid`) with stdio closed,
/// so Brave can be closed completely while CatchyAll keeps running in the KDE tray.
fn spawn_catchyall_detached() -> Result<()> {
    let gui_bin = find_sibling_binary("catchyall");
    let mut cmd = Command::new(&gui_bin);
    cmd.arg("--from-browser")
        .stdin(Stdio::null())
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
            "Failed to launch {}",
            "Impossibile avviare {}",
            gui_bin.display()
        )
    })?;
    Ok(())
}

fn wait_for_socket(path: &PathBuf, timeout: Duration) -> Result<UnixStream> {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(stream) = UnixStream::connect(path) {
            return Ok(stream);
        }
        std::thread::sleep(Duration::from_millis(80));
    }
    Err(anyhow!(
        "Timed out waiting for catchyalld socket at {}",
        path.display()
    ))
}
