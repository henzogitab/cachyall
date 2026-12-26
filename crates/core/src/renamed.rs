//! Up to 1.2.0 the app was called CachyAll: its data are moved to the new place once.
use crate::config::AppPaths;
use crate::i18n::t;
use crate::tr;
use anyhow::{Result, anyhow, bail};
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const OLD_NAME: &str = "cachyall";
const NEW_NAME: &str = "catchyall";
/// Copy of the database made before changing it, kept for a week.
const BACKUP: &str = "state.db.cachyall-backup";
const BACKUP_DAYS: u64 = 7;

fn old_data_dir(paths: &AppPaths) -> PathBuf {
    paths.data_dir.with_file_name(OLD_NAME)
}

/// The database to read the language from, also before the data are moved.
pub fn readable_db(paths: &AppPaths) -> PathBuf {
    let old = old_data_dir(paths).join("state.db");
    if !paths.db_path.exists() && old.exists() {
        old
    } else {
        paths.db_path.clone()
    }
}

/// Moves the data of CachyAll, if there are any. To be called before opening the database.
/// On error nothing has been changed, and the app must not start with empty data.
pub fn move_old_data(paths: &AppPaths) -> Result<()> {
    let old = old_data_dir(paths);
    let is_needed = || !paths.db_path.exists() && old.join("state.db").exists();
    if !is_needed() {
        return Ok(());
    }
    stop_old_daemon(&paths.socket_path.with_file_name("cachyall.sock"))?;
    // Only if empty: anything else in there is not ours to delete
    let _ = std::fs::remove_dir(&paths.data_dir);
    match std::fs::rename(&old, &paths.data_dir) {
        Ok(()) => Ok(()),
        // Another program of the app has just done it
        Err(_) if !is_needed() => Ok(()),
        Err(e) => Err(anyhow!(tr!(
            "Cannot move the data of CachyAll from {} to {}: {e}",
            "Impossibile spostare i dati di CachyAll da {} a {}: {e}",
            old.display(),
            paths.data_dir.display()
        ))),
    }
}

/// Closes CachyAll if it is running, and waits until it has saved everything.
fn stop_old_daemon(socket: &Path) -> Result<()> {
    let Ok(mut stream) = UnixStream::connect(socket) else {
        return Ok(());
    };
    let pid = peer_pid(&stream);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.write_all(b"{\"cmd\":\"shutdown\"}\n");
    let _ = BufReader::new(stream).read_line(&mut String::new());
    for _ in 0..150 {
        let is_running = match pid {
            // A closed program stays listed as Z until who started it notices
            Some(pid) => std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .is_ok_and(|stat| !stat.contains(") Z ")),
            None => socket.exists(),
        };
        if !is_running {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    bail!(t(
        "CachyAll, the old version, is still running: close it and open CatchyAll again",
        "CachyAll, la vecchia versione, è ancora in esecuzione: chiudila e riapri CatchyAll"
    ))
}

fn peer_pid(stream: &UnixStream) -> Option<i32> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `cred` and `len` are valid and of the size declared
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast(),
            &mut len,
        )
    };
    (rc == 0 && cred.pid > 0).then_some(cred.pid)
}

/// The folder the paths written in this database may still point to, and the new one.
fn moved_dirs(db: &Path) -> Vec<(String, String)> {
    let Some(dir) = db.parent().filter(|d| d.ends_with(NEW_NAME)) else {
        return Vec::new();
    };
    // Some paths are saved with the links of the home folder already followed
    let real = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let mut dirs = vec![dir.to_path_buf()];
    if real != dir && real.ends_with(NEW_NAME) {
        dirs.push(real);
    }
    dirs.iter()
        .filter_map(|d| {
            let old = d.with_file_name(OLD_NAME);
            Some((old.to_str()?.to_string(), d.to_str()?.to_string()))
        })
        .collect()
}

/// Corrects the paths inside the data folder, all or none. The rest is left as it is.
pub(crate) fn update_paths(conn: &mut rusqlite::Connection, db: &Path) -> Result<()> {
    let dirs = moved_dirs(db);
    let is_old: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM settings) OR EXISTS (SELECT 1 FROM downloads)
             OR EXISTS (SELECT 1 FROM vault_items)",
        [],
        |row| row.get(0),
    )?;
    if is_old && !dirs.is_empty() {
        let backup = db.with_file_name(BACKUP);
        let _ = std::fs::remove_file(&backup);
        conn.execute("VACUUM INTO ?1", [backup.to_string_lossy()])?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&backup, std::fs::Permissions::from_mode(0o600))?;
    }
    let tx = conn.transaction()?;
    for (old, new) in &dirs {
        for (table, column) in [
            ("downloads", "part_path"),
            ("downloads", "dest_dir"),
            ("follows", "dest_dir"),
            ("vault_items", "vault_path"),
            ("vault_items", "dest_dir"),
            ("vault_cleanup", "part_path"),
            ("pending_vault_renames", "src_path"),
            ("pending_vault_renames", "dst_path"),
        ] {
            tx.execute(
                &format!(
                    "UPDATE {table} SET {column} = ?2 || substr({column}, length(?1) + 1)
                     WHERE {column} = ?1 OR substr({column}, 1, length(?1) + 1) = ?1 || '/'"
                ),
                [old, new],
            )?;
        }
        let saved: rusqlite::Result<String> = tx.query_row(
            "SELECT value FROM settings WHERE key = 'app_settings'",
            [],
            |row| row.get(0),
        );
        if let Ok(raw) = saved
            && let Ok(mut settings) = serde_json::from_str::<serde_json::Value>(&raw)
        {
            replace_dir(&mut settings, old, new);
            tx.execute(
                "UPDATE settings SET value = ?1 WHERE key = 'app_settings'",
                [settings.to_string()],
            )?;
        }
    }
    tx.pragma_update(None, "user_version", 9i64)?;
    tx.commit()?;
    Ok(())
}

fn replace_dir(value: &mut serde_json::Value, old: &str, new: &str) {
    use serde_json::Value;
    match value {
        Value::String(text) => {
            if let Some(rest) = text.strip_prefix(old)
                && (rest.is_empty() || rest.starts_with('/'))
            {
                *text = format!("{new}{rest}");
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|v| replace_dir(v, old, new)),
        Value::Object(map) => map.values_mut().for_each(|v| replace_dir(v, old, new)),
        _ => {}
    }
}

/// Deletes the copy made before the change, once it has been of no use for a while.
pub(crate) fn remove_old_backup(db: &Path) {
    let backup = db.with_file_name(BACKUP);
    let age = std::fs::metadata(&backup)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|time| time.elapsed().ok());
    if age.is_some_and(|age| age.as_secs() > BACKUP_DAYS * 24 * 3600) {
        let _ = std::fs::remove_file(&backup);
    }
}
