use crate::config::AppPaths;
use crate::models::{
    ChunkState, DownloadHeaders, DownloadKind, DownloadRecord, DownloadStatus, Follow, FollowKind,
    MediaOptions, Settings, VaultRecord,
};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use uuid::Uuid;

pub struct Database {
    conn: Mutex<Connection>,
}

impl Database {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path).context("Failed to open SQLite state database")?;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "secure_delete", "ON")?;

        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS downloads (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                filename TEXT NOT NULL,
                dest_dir TEXT NOT NULL,
                part_path TEXT NOT NULL,
                headers_json TEXT NOT NULL,
                total_size INTEGER,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                etag TEXT,
                last_modified TEXT,
                supports_ranges INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                error_message TEXT,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS chunks (
                download_id TEXT NOT NULL,
                chunk_index INTEGER NOT NULL,
                start_byte INTEGER NOT NULL,
                current_byte INTEGER NOT NULL,
                end_byte INTEGER NOT NULL,
                done INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (download_id, chunk_index),
                FOREIGN KEY (download_id) REFERENCES downloads(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS vault_items (
                id TEXT PRIMARY KEY,
                vault_path TEXT NOT NULL,
                dest_dir TEXT NOT NULL,
                size_bytes INTEGER NOT NULL DEFAULT 0,
                content_encrypted INTEGER NOT NULL DEFAULT 0,
                uses_file_password INTEGER NOT NULL DEFAULT 0,
                salt_hex TEXT,
                nonce_hex TEXT NOT NULL,
                meta_cipher_hex TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS pending_vault_renames (
                src_path TEXT PRIMARY KEY,
                dst_path TEXT NOT NULL
            );
            ",
        )?;

        // Versioned schema migrations using SQLite's native PRAGMA user_version
        let current_version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if current_version < 1 {
            let existing_cols = table_columns(&conn, "downloads")?;
            if !existing_cols.iter().any(|c| c == "kind") {
                conn.execute(
                    "ALTER TABLE downloads ADD COLUMN kind TEXT NOT NULL DEFAULT 'http'",
                    [],
                )?;
            }
            if !existing_cols.iter().any(|c| c == "media_options_json") {
                conn.execute(
                    "ALTER TABLE downloads ADD COLUMN media_options_json TEXT",
                    [],
                )?;
            }
            if !existing_cols.iter().any(|c| c == "priority") {
                conn.execute(
                    "ALTER TABLE downloads ADD COLUMN priority INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
            if !existing_cols.iter().any(|c| c == "expected_checksum") {
                conn.execute(
                    "ALTER TABLE downloads ADD COLUMN expected_checksum TEXT",
                    [],
                )?;
            }
            conn.pragma_update(None, "user_version", 1i64)?;
        }
        if current_version < 2 {
            let existing_cols = table_columns(&conn, "downloads")?;
            if !existing_cols.iter().any(|c| c == "requires_file_password") {
                conn.execute(
                    "ALTER TABLE downloads ADD COLUMN requires_file_password INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
            conn.pragma_update(None, "user_version", 2i64)?;
        }
        if current_version < 3 {
            let existing_cols = table_columns(&conn, "downloads")?;
            for (name, decl) in [
                ("dest_mount", "TEXT"),
                ("vault_mount", "TEXT"),
                ("vault_synced_bytes", "INTEGER NOT NULL DEFAULT 0"),
            ] {
                if !existing_cols.iter().any(|c| c == name) {
                    conn.execute(
                        &format!("ALTER TABLE downloads ADD COLUMN {name} {decl}"),
                        [],
                    )?;
                }
            }
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS known_vault_mounts (path TEXT PRIMARY KEY);
                 CREATE TABLE IF NOT EXISTS vault_cleanup (
                     part_path TEXT PRIMARY KEY,
                     mount TEXT NOT NULL
                 );",
            )?;
            conn.pragma_update(None, "user_version", 3i64)?;
        }
        if current_version < 4 {
            let existing_cols = table_columns(&conn, "downloads")?;
            if !existing_cols.iter().any(|c| c == "checksum_url") {
                conn.execute("ALTER TABLE downloads ADD COLUMN checksum_url TEXT", [])?;
            }
            conn.pragma_update(None, "user_version", 4i64)?;
        }
        if current_version < 5 {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS follows (
                     id TEXT PRIMARY KEY,
                     url TEXT NOT NULL,
                     title TEXT NOT NULL,
                     kind TEXT NOT NULL,
                     interval_minutes INTEGER NOT NULL,
                     dest_dir TEXT NOT NULL,
                     media_options_json TEXT,
                     auto_download INTEGER NOT NULL,
                     paused INTEGER NOT NULL,
                     last_check INTEGER,
                     last_error TEXT,
                     created_at INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS follow_seen (
                     follow_id TEXT NOT NULL REFERENCES follows(id) ON DELETE CASCADE,
                     item_hash TEXT NOT NULL,
                     PRIMARY KEY (follow_id, item_hash)
                 ) WITHOUT ROWID;",
            )?;
            conn.pragma_update(None, "user_version", 5i64)?;
        }
        if current_version < 6 {
            let existing_cols = table_columns(&conn, "downloads")?;
            if !existing_cols.iter().any(|c| c == "mirrors_json") {
                conn.execute("ALTER TABLE downloads ADD COLUMN mirrors_json TEXT", [])?;
            }
            conn.pragma_update(None, "user_version", 6i64)?;
        }

        if current_version < 7 {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS known_remote_mounts (path TEXT PRIMARY KEY);",
            )?;
            conn.pragma_update(None, "user_version", 7i64)?;
        }
        if current_version < 8 {
            let existing_cols = table_columns(&conn, "downloads")?;
            if !existing_cols.iter().any(|c| c == "privacy_json") {
                conn.execute("ALTER TABLE downloads ADD COLUMN privacy_json TEXT", [])?;
            }
            conn.pragma_update(None, "user_version", 8i64)?;
        }
        if current_version < 9 {
            crate::renamed::update_paths(&mut conn, path)?;
        }
        crate::renamed::remove_old_backup(path);

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// The language chosen in the settings, for the programs that do not talk to the daemon.
    pub fn saved_language(path: &Path) -> crate::models::Language {
        #[derive(serde::Deserialize)]
        struct Saved {
            language: crate::models::Language,
        }
        let read = || -> Result<Saved> {
            let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
            let raw: String = Connection::open_with_flags(path, flags)?.query_row(
                "SELECT value FROM settings WHERE key = 'app_settings'",
                [],
                |row| row.get(0),
            )?;
            Ok(serde_json::from_str(&raw)?)
        };
        read().map(|s| s.language).unwrap_or_default()
    }

    pub fn load_settings(&self, paths: &AppPaths) -> Result<Settings> {
        let conn = self.conn.lock().unwrap();
        let json: Option<String> = conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'app_settings'",
                [],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(raw) = json
            && let Ok(mut settings) = serde_json::from_str::<Settings>(&raw)
        {
            if settings.categories.is_empty() {
                settings.categories = paths.default_categories();
            }
            // Up to 1.1.0 these file types were saved with their Italian name
            for rule in &mut settings.categories {
                let name = match rule.name.as_str() {
                    "Archivi" => "Archives",
                    "Documenti" => "Documents",
                    "Immagini" => "Images",
                    _ => continue,
                };
                rule.name = name.into();
            }
            return Ok(settings);
        }

        Ok(Settings {
            partials_dir: paths.default_partials_dir.clone(),
            default_download_dir: paths.default_download_dir.clone(),
            max_concurrent: 3,
            connections_per_download: 6,
            speed_limit_bps: None,
            categories: paths.default_categories(),
            proxy_url: None,
            theme: crate::models::ThemeMode::Dark,
            language: crate::models::Language::En,
            conflict_policy: crate::models::ConflictPolicy::Rename,
            ytdlp_cookies_browser: None,
            schedule: crate::models::ScheduleConfig::default(),
            debrid: crate::models::DebridConfig::default(),
            privacy: crate::models::PrivacyConfig::default(),
            vault_auto_lock_minutes: 0,
            privacy_rules: Vec::new(),
            vault_lock_with_screen: false,
            auto_verify_checksum: true,
            vpn_only: false,
            vpn_interface: None,
            pause_on_metered: false,
        })
    }

    pub fn save_settings(&self, settings: &Settings) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let raw = serde_json::to_string(settings)?;
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('app_settings', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![raw],
        )?;
        Ok(())
    }

    /// On startup, any download that was mid-flight when the process exited or crashed
    /// is transitioned to `paused` so its partial chunks can be resumed cleanly.
    pub fn recover_interrupted(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE downloads SET status = 'paused' WHERE status IN ('downloading', 'probing', 'finalizing')",
            [],
        )?;
        Ok(())
    }

    pub fn upsert_download(&self, rec: &DownloadRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let headers_json = serde_json::to_string(&rec.headers)?;
        let media_options_json = rec
            .media_options
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        conn.execute(
            "INSERT INTO downloads (
                id, url, filename, dest_dir, part_path, headers_json,
                total_size, downloaded_bytes, etag, last_modified,
                supports_ranges, status, error_message, created_at,
                kind, media_options_json, priority, expected_checksum, requires_file_password,
                dest_mount, vault_mount, checksum_url, mirrors_json, privacy_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24)
            ON CONFLICT(id) DO UPDATE SET
                url = excluded.url,
                filename = excluded.filename,
                dest_dir = excluded.dest_dir,
                part_path = excluded.part_path,
                headers_json = excluded.headers_json,
                total_size = excluded.total_size,
                downloaded_bytes = excluded.downloaded_bytes,
                etag = excluded.etag,
                last_modified = excluded.last_modified,
                supports_ranges = excluded.supports_ranges,
                status = excluded.status,
                error_message = excluded.error_message,
                kind = excluded.kind,
                media_options_json = excluded.media_options_json,
                priority = excluded.priority,
                expected_checksum = excluded.expected_checksum,
                requires_file_password = excluded.requires_file_password,
                dest_mount = excluded.dest_mount,
                vault_mount = excluded.vault_mount,
                checksum_url = excluded.checksum_url,
                mirrors_json = excluded.mirrors_json,
                privacy_json = excluded.privacy_json",
            params![
                rec.id.to_string(),
                rec.url,
                rec.filename,
                rec.dest_dir.to_string_lossy().as_ref(),
                rec.part_path.to_string_lossy().as_ref(),
                headers_json,
                rec.total_size.map(|v| v as i64),
                rec.downloaded_bytes as i64,
                rec.etag,
                rec.last_modified,
                if rec.supports_ranges { 1i64 } else { 0i64 },
                rec.status.as_str(),
                rec.error_message,
                rec.created_at,
                rec.kind.as_str(),
                media_options_json,
                rec.priority as i64,
                rec.expected_checksum,
                if rec.requires_file_password { 1i64 } else { 0i64 },
                rec.dest_mount.as_ref().map(|p| p.to_string_lossy()),
                rec.vault_mount.as_ref().map(|p| p.to_string_lossy()),
                rec.checksum_url,
                serde_json::to_string(&rec.mirrors)?,
                rec.privacy.map(|p| serde_json::to_string(&p)).transpose()?,
            ],
        )?;
        Ok(())
    }

    pub fn update_download_progress(
        &self,
        id: Uuid,
        downloaded_bytes: u64,
        status: DownloadStatus,
        error_message: Option<&str>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE downloads SET downloaded_bytes = ?1, status = ?2, error_message = ?3 WHERE id = ?4",
            params![
                downloaded_bytes as i64,
                status.as_str(),
                error_message,
                id.to_string(),
            ],
        )?;
        Ok(())
    }

    /// Zero-history policy: permanently deletes a completed or cancelled download
    /// (and all its chunk records via ON DELETE CASCADE).
    pub fn delete_download(&self, id: Uuid) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM downloads WHERE id = ?1",
            params![id.to_string()],
        )?;
        Ok(())
    }

    pub fn list_downloads(&self) -> Result<Vec<DownloadRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, url, filename, dest_dir, part_path, headers_json,
                    total_size, downloaded_bytes, etag, last_modified,
                    supports_ranges, status, error_message, created_at,
                    kind, media_options_json, priority, expected_checksum,
                    requires_file_password, dest_mount, vault_mount, checksum_url, mirrors_json,
                    privacy_json
             FROM downloads
             ORDER BY priority DESC, created_at ASC",
        )?;

        let rows = stmt.query_map([], |row| {
            let id_str: String = row.get(0)?;
            let headers_json: String = row.get(5)?;
            let total_size: Option<i64> = row.get(6)?;
            let downloaded_bytes: i64 = row.get(7)?;
            let supports_ranges: i64 = row.get(10)?;
            let status_str: String = row.get(11)?;
            let kind_str: String = row.get(14)?;
            let media_opts_json: Option<String> = row.get(15)?;
            let priority: i64 = row.get(16)?;
            let expected_checksum: Option<String> = row.get(17)?;

            Ok(DownloadRecord {
                id: Uuid::parse_str(&id_str).unwrap_or_else(|_| Uuid::new_v4()),
                kind: DownloadKind::from_str(&kind_str),
                media_options: media_opts_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<MediaOptions>(s).ok()),
                url: row.get(1)?,
                filename: row.get(2)?,
                dest_dir: PathBuf::from(row.get::<_, String>(3)?),
                part_path: PathBuf::from(row.get::<_, String>(4)?),
                headers: serde_json::from_str::<DownloadHeaders>(&headers_json).unwrap_or_default(),
                total_size: total_size.map(|v| v.max(0) as u64),
                downloaded_bytes: downloaded_bytes.max(0) as u64,
                etag: row.get(8)?,
                last_modified: row.get(9)?,
                supports_ranges: supports_ranges != 0,
                status: DownloadStatus::from_str(&status_str),
                error_message: row.get(12)?,
                created_at: row.get(13)?,
                priority: priority as i32,
                expected_checksum,
                requires_file_password: row.get::<_, i64>(18)? != 0,
                dest_mount: row.get::<_, Option<String>>(19)?.map(PathBuf::from),
                vault_mount: row.get::<_, Option<String>>(20)?.map(PathBuf::from),
                checksum_url: row.get(21)?,
                mirrors: row
                    .get::<_, Option<String>>(22)?
                    .and_then(|m| serde_json::from_str(&m).ok())
                    .unwrap_or_default(),
                privacy: row
                    .get::<_, Option<String>>(23)?
                    .and_then(|p| serde_json::from_str(&p).ok()),
            })
        })?;

        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    pub fn list_follows(&self) -> Result<Vec<Follow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, url, title, kind, interval_minutes, dest_dir, media_options_json,
                    auto_download, paused, last_check, last_error, created_at
             FROM follows ORDER BY created_at",
        )?;
        let rows = stmt.query_map([], |row| {
            let options: Option<String> = row.get(6)?;
            Ok(Follow {
                id: Uuid::parse_str(&row.get::<_, String>(0)?).unwrap_or_default(),
                url: row.get(1)?,
                title: row.get(2)?,
                kind: if row.get::<_, String>(3)? == "file" {
                    FollowKind::File
                } else {
                    FollowKind::Media
                },
                interval_minutes: row.get(4)?,
                dest_dir: PathBuf::from(row.get::<_, String>(5)?),
                media_options: options.and_then(|o| serde_json::from_str(&o).ok()),
                auto_download: row.get(7)?,
                paused: row.get(8)?,
                last_check: row.get(9)?,
                last_error: row.get(10)?,
                created_at: row.get(11)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn upsert_follow(&self, f: &Follow) -> Result<()> {
        let options = f
            .media_options
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO follows (
                id, url, title, kind, interval_minutes, dest_dir, media_options_json,
                auto_download, paused, last_check, last_error, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
            ON CONFLICT(id) DO UPDATE SET
                title = excluded.title,
                interval_minutes = excluded.interval_minutes,
                dest_dir = excluded.dest_dir,
                media_options_json = excluded.media_options_json,
                auto_download = excluded.auto_download,
                paused = excluded.paused,
                last_check = excluded.last_check,
                last_error = excluded.last_error",
            params![
                f.id.to_string(),
                f.url,
                f.title,
                match f.kind {
                    FollowKind::File => "file",
                    FollowKind::Media => "media",
                },
                f.interval_minutes,
                f.dest_dir.to_string_lossy().as_ref(),
                options,
                f.auto_download,
                f.paused,
                f.last_check,
                f.last_error,
                f.created_at,
            ],
        )?;
        Ok(())
    }

    /// Also forgets everything seen there.
    pub fn delete_follow(&self, id: Uuid) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM follows WHERE id = ?1", params![id.to_string()])?;
        Ok(())
    }

    pub fn follow_seen(&self, id: Uuid) -> Result<std::collections::HashSet<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT item_hash FROM follow_seen WHERE follow_id = ?1")?;
        let rows = stmt.query_map(params![id.to_string()], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn add_follow_seen(&self, id: Uuid, hashes: &[String]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        for hash in hashes {
            tx.execute(
                "INSERT OR IGNORE INTO follow_seen (follow_id, item_hash)
                 SELECT ?1, ?2 WHERE EXISTS (SELECT 1 FROM follows WHERE id = ?1)",
                params![id.to_string(), hash],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Bytes of a download inside an encrypted mount that are known to be safely stored.
    pub fn vault_synced_bytes(&self, id: Uuid) -> Result<u64> {
        let conn = self.conn.lock().unwrap();
        let n: Option<i64> = conn
            .query_row(
                "SELECT vault_synced_bytes FROM downloads WHERE id = ?1",
                params![id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(n.unwrap_or(0).max(0) as u64)
    }

    pub fn set_vault_synced_bytes(&self, id: Uuid, bytes: u64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE downloads SET vault_synced_bytes = ?1 WHERE id = ?2",
            params![bytes as i64, id.to_string()],
        )?;
        Ok(())
    }

    pub fn list_known_vault_mounts(&self) -> Result<Vec<PathBuf>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT path FROM known_vault_mounts")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0).map(PathBuf::from))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn add_known_vault_mount(&self, mount: &Path) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO known_vault_mounts (path) VALUES (?1)",
            params![mount.to_string_lossy().as_ref()],
        )?;
        Ok(())
    }

    pub fn list_known_remote_mounts(&self) -> Result<Vec<PathBuf>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT path FROM known_remote_mounts")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0).map(PathBuf::from))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn add_known_remote_mount(&self, mount: &Path) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO known_remote_mounts (path) VALUES (?1)",
            params![mount.to_string_lossy().as_ref()],
        )?;
        Ok(())
    }

    /// Unfinished files to delete once their (currently locked) mount is opened again.
    pub fn list_vault_cleanup(&self) -> Result<Vec<(PathBuf, PathBuf)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT part_path, mount FROM vault_cleanup")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                PathBuf::from(row.get::<_, String>(0)?),
                PathBuf::from(row.get::<_, String>(1)?),
            ))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn add_vault_cleanup(&self, part_path: &Path, mount: &Path) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO vault_cleanup (part_path, mount) VALUES (?1, ?2)",
            params![
                part_path.to_string_lossy().as_ref(),
                mount.to_string_lossy().as_ref()
            ],
        )?;
        Ok(())
    }

    pub fn remove_vault_cleanup(&self, part_path: &Path) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM vault_cleanup WHERE part_path = ?1",
            params![part_path.to_string_lossy().as_ref()],
        )?;
        Ok(())
    }

    pub fn save_chunks(&self, download_id: Uuid, chunks: &[ChunkState]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let id_str = download_id.to_string();
        tx.execute(
            "DELETE FROM chunks WHERE download_id = ?1",
            params![&id_str],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO chunks (download_id, chunk_index, start_byte, current_byte, end_byte, done)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for c in chunks {
                stmt.execute(params![
                    &id_str,
                    c.chunk_index as i64,
                    c.start_byte as i64,
                    c.current_byte as i64,
                    c.end_byte as i64,
                    if c.done { 1i64 } else { 0i64 },
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn update_chunk(&self, download_id: Uuid, chunk: &ChunkState) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE chunks SET current_byte = ?1, done = ?2 WHERE download_id = ?3 AND chunk_index = ?4",
            params![
                chunk.current_byte as i64,
                if chunk.done { 1i64 } else { 0i64 },
                download_id.to_string(),
                chunk.chunk_index as i64,
            ],
        )?;
        Ok(())
    }

    pub fn load_chunks(&self, download_id: Uuid) -> Result<Vec<ChunkState>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT chunk_index, start_byte, current_byte, end_byte, done
             FROM chunks
             WHERE download_id = ?1
             ORDER BY chunk_index ASC",
        )?;

        let rows = stmt.query_map(params![download_id.to_string()], |row| {
            Ok(ChunkState {
                chunk_index: row.get::<_, i64>(0)? as u32,
                start_byte: row.get::<_, i64>(1)? as u64,
                current_byte: row.get::<_, i64>(2)? as u64,
                end_byte: row.get::<_, i64>(3)? as u64,
                done: row.get::<_, i64>(4)? != 0,
            })
        })?;

        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    pub fn insert_vault_item(&self, item: &VaultRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO vault_items (
                id, vault_path, dest_dir, size_bytes, content_encrypted,
                uses_file_password, salt_hex, nonce_hex, meta_cipher_hex, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            ON CONFLICT(id) DO UPDATE SET
                vault_path = excluded.vault_path,
                dest_dir = excluded.dest_dir,
                size_bytes = excluded.size_bytes,
                content_encrypted = excluded.content_encrypted,
                uses_file_password = excluded.uses_file_password,
                salt_hex = excluded.salt_hex,
                nonce_hex = excluded.nonce_hex,
                meta_cipher_hex = excluded.meta_cipher_hex",
            params![
                item.id.to_string(),
                item.vault_path.to_string_lossy().as_ref(),
                item.dest_dir.to_string_lossy().as_ref(),
                item.size_bytes as i64,
                if item.content_encrypted { 1i64 } else { 0i64 },
                if item.uses_file_password { 1i64 } else { 0i64 },
                item.salt_hex,
                item.nonce_hex,
                item.meta_cipher_hex,
                item.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_vault_item(&self, id: Uuid) -> Result<Option<VaultRecord>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT id, vault_path, dest_dir, size_bytes, content_encrypted,
                        uses_file_password, salt_hex, nonce_hex, meta_cipher_hex, created_at
                 FROM vault_items WHERE id = ?1",
                params![id.to_string()],
                |row| {
                    let id_str: String = row.get(0)?;
                    Ok(VaultRecord {
                        id: Uuid::parse_str(&id_str).unwrap_or_else(|_| Uuid::new_v4()),
                        vault_path: PathBuf::from(row.get::<_, String>(1)?),
                        dest_dir: PathBuf::from(row.get::<_, String>(2)?),
                        size_bytes: row.get::<_, i64>(3)?.max(0) as u64,
                        content_encrypted: row.get::<_, i64>(4)? != 0,
                        uses_file_password: row.get::<_, i64>(5)? != 0,
                        salt_hex: row.get(6)?,
                        nonce_hex: row.get(7)?,
                        meta_cipher_hex: row.get(8)?,
                        created_at: row.get(9)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_vault_items(&self) -> Result<Vec<VaultRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, vault_path, dest_dir, size_bytes, content_encrypted,
                    uses_file_password, salt_hex, nonce_hex, meta_cipher_hex, created_at
             FROM vault_items
             ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            let id_str: String = row.get(0)?;
            Ok(VaultRecord {
                id: Uuid::parse_str(&id_str).unwrap_or_else(|_| Uuid::new_v4()),
                vault_path: PathBuf::from(row.get::<_, String>(1)?),
                dest_dir: PathBuf::from(row.get::<_, String>(2)?),
                size_bytes: row.get::<_, i64>(3)?.max(0) as u64,
                content_encrypted: row.get::<_, i64>(4)? != 0,
                uses_file_password: row.get::<_, i64>(5)? != 0,
                salt_hex: row.get(6)?,
                nonce_hex: row.get(7)?,
                meta_cipher_hex: row.get(8)?,
                created_at: row.get(9)?,
            })
        })?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    pub fn delete_vault_item(&self, id: Uuid) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM vault_items WHERE id = ?1",
            params![id.to_string()],
        )?;
        Ok(())
    }

    /// Atomically commits updated settings (new Master salt/verifier), all re-encrypted
    /// Vault metadata records, and the journal of staged `.reenc` renames in one SQLite transaction.
    pub fn commit_master_rotation(
        &self,
        settings: &Settings,
        items: &[VaultRecord],
        renames: &[(PathBuf, PathBuf)],
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let raw = serde_json::to_string(settings)?;
        tx.execute(
            "INSERT INTO settings (key, value) VALUES ('app_settings', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![raw],
        )?;
        for item in items {
            tx.execute(
                "UPDATE vault_items SET nonce_hex = ?1, meta_cipher_hex = ?2 WHERE id = ?3",
                params![item.nonce_hex, item.meta_cipher_hex, item.id.to_string()],
            )?;
        }
        for (src, dst) in renames {
            tx.execute(
                "INSERT OR REPLACE INTO pending_vault_renames (src_path, dst_path) VALUES (?1, ?2)",
                params![
                    src.to_string_lossy().as_ref(),
                    dst.to_string_lossy().as_ref()
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_pending_vault_renames(&self) -> Result<Vec<(PathBuf, PathBuf)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT src_path, dst_path FROM pending_vault_renames")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                PathBuf::from(row.get::<_, String>(0)?),
                PathBuf::from(row.get::<_, String>(1)?),
            ))
        })?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    pub fn remove_pending_vault_rename(&self, src: &Path) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM pending_vault_renames WHERE src_path = ?1",
            params![src.to_string_lossy().as_ref()],
        )?;
        Ok(())
    }
}

fn table_columns(conn: &Connection, table: &str) -> Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    let mut cols = Vec::new();
    for r in rows {
        cols.push(r?);
    }
    Ok(cols)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_of_version_1_1_0_keep_their_folders() {
        let file = std::env::temp_dir().join(format!("catchyall-{}.db", uuid::Uuid::new_v4()));
        let paths = AppPaths::discover();
        let db = Database::open(&file).unwrap();
        let mut old = db.load_settings(&paths).unwrap();
        let archives = &mut old.categories[3];
        assert_eq!(archives.name, "Archives");
        archives.name = "Archivi".into();
        archives.dest_dir = Some("/data/zip".into());
        db.save_settings(&old).unwrap();

        let new = db.load_settings(&paths).unwrap();
        assert_eq!(new.categories[3].name, "Archives");
        assert_eq!(new.categories[3].dest_dir, Some("/data/zip".into()));
        drop(db);
        std::fs::remove_file(&file).unwrap();
    }
}
