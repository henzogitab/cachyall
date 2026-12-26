//! The data of CachyAll, the name up to 1.2.0, become those of CatchyAll.
use catchyall_core::renamed::{move_old_data, readable_db};
use catchyall_core::*;
use std::path::{Path, PathBuf};

fn paths_in(base: &Path, name: &str) -> AppPaths {
    let data_dir = base.join("share").join(name);
    AppPaths {
        default_partials_dir: data_dir.join("partials"),
        db_path: data_dir.join("state.db"),
        socket_path: base.join(format!("{name}.sock")),
        default_download_dir: base.join("dl"),
        default_video_dir: base.join("dl"),
        default_audio_dir: base.join("dl"),
        default_document_dir: base.join("dl"),
        data_dir,
    }
}

fn base() -> PathBuf {
    let base = std::env::temp_dir().join(format!("catchyall-renamed-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(base.join("dl")).unwrap();
    base
}

fn part_path(paths: &AppPaths) -> String {
    let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
    conn.query_row("SELECT part_path FROM downloads", [], |r| r.get(0))
        .unwrap()
}

/// As left by 1.2.0, with an unfinished download.
fn old_data(paths: &AppPaths) {
    std::fs::create_dir_all(&paths.default_partials_dir).unwrap();
    let part = paths.default_partials_dir.join("x.part");
    std::fs::write(&part, "half").unwrap();
    let database = db::Database::open(&paths.db_path).unwrap();
    let mut settings = database.load_settings(paths).unwrap();
    settings.language = Language::It;
    // Similar, but not inside the folder of the app
    settings.default_download_dir = paths.data_dir.with_file_name("cachyall-films");
    database.save_settings(&settings).unwrap();
    drop(database);
    let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
    conn.execute(
        "INSERT INTO downloads (id, url, filename, dest_dir, part_path, headers_json, status, created_at)
         VALUES (?1, 'https://e.test/x', 'x', '/dl', ?2, '{}', 'paused', 1)",
        [uuid::Uuid::new_v4().to_string(), part.to_string_lossy().into()],
    )
    .unwrap();
    conn.pragma_update(None, "user_version", 8i64).unwrap();
}

#[test]
fn everything_is_moved_once() {
    let base = base();
    let (old, new) = (paths_in(&base, "cachyall"), paths_in(&base, "catchyall"));
    old_data(&old);
    assert_eq!(readable_db(&new), old.db_path);
    move_old_data(&new).unwrap();
    move_old_data(&new).unwrap();
    assert!(!old.data_dir.exists());
    assert_eq!(readable_db(&new), new.db_path);

    let database = db::Database::open(&new.db_path).unwrap();
    let settings = database.load_settings(&new).unwrap();
    assert_eq!(settings.language, Language::It);
    assert_eq!(settings.partials_dir, new.default_partials_dir);
    assert!(settings.default_download_dir.ends_with("cachyall-films"));
    let part = part_path(&new);
    assert_eq!(Path::new(&part), new.default_partials_dir.join("x.part"));
    assert_eq!(std::fs::read(&part).unwrap(), b"half");
    assert!(new.data_dir.join("state.db.cachyall-backup").exists());
    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn data_already_there_are_never_replaced() {
    let base = base();
    let (old, new) = (paths_in(&base, "cachyall"), paths_in(&base, "catchyall"));
    old_data(&old);
    drop(db::Database::open(&new.db_path).unwrap());
    move_old_data(&new).unwrap();
    assert!(old.db_path.exists() && new.db_path.exists());
    // The old ones are still those of CachyAll
    assert!(part_path(&old).contains("/cachyall/partials/"));

    // Files that are not of the app: it stops, and nothing is lost
    std::fs::remove_dir_all(&new.data_dir).unwrap();
    std::fs::create_dir_all(new.data_dir.join("other")).unwrap();
    assert!(move_old_data(&new).is_err());
    assert!(old.db_path.exists() && new.data_dir.join("other").exists());
    std::fs::remove_dir_all(&base).unwrap();
}
