use catchyall_core::db::Database;
use catchyall_core::vault::{
    VaultMetadata, encrypt_file_streaming, encrypt_metadata, init_master_passphrase,
};
use catchyall_core::{AppPaths, ConflictPolicy, DownloadEngine, PrivacyMode, VaultRecord};
use std::path::PathBuf;
use uuid::Uuid;

fn make_test_paths(tag: &str) -> (PathBuf, AppPaths) {
    let base = std::env::temp_dir().join(format!("catchyall-vds-{tag}-{}", Uuid::new_v4()));
    let dest = base.join("downloads");
    std::fs::create_dir_all(&dest).unwrap();
    let paths = AppPaths {
        data_dir: base.clone(),
        default_partials_dir: base.join("partials"),
        db_path: base.join("state.db"),
        socket_path: base.join("test.sock"),
        default_download_dir: dest.clone(),
        default_video_dir: dest.join("Video"),
        default_audio_dir: dest.join("Music"),
        default_document_dir: dest.join("Documents"),
    };
    (base, paths)
}

#[tokio::test]
async fn scenario1_change_master_aborts_if_vault_file_missing() {
    let (base, paths) = make_test_paths("s1");
    let engine = DownloadEngine::new(&paths).unwrap();
    engine
        .set_privacy_mode(PrivacyMode::VaultEncrypted, "master-old".into(), false)
        .await
        .unwrap();

    // Insert a vault record whose file is on a "disconnected drive" (non-existent path)
    let db = Database::open(&paths.db_path).unwrap();
    let settings = engine.get_settings().await;
    let key = catchyall_core::vault::verify_master_passphrase(
        "master-old",
        settings.privacy.master_salt.as_deref().unwrap(),
        settings.privacy.master_verifier.as_deref().unwrap(),
    )
    .unwrap();
    let (nonce_hex, meta_cipher_hex) = encrypt_metadata(
        &key,
        &VaultMetadata {
            original_filename: "missing.bin".into(),
        },
    )
    .unwrap();
    db.insert_vault_item(&VaultRecord {
        id: Uuid::new_v4(),
        vault_path: base.join("unmounted/ca_missing.cachyvault"),
        dest_dir: base.join("unmounted"),
        size_bytes: 1234,
        content_encrypted: true,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex,
        meta_cipher_hex,
        created_at: 0,
    })
    .unwrap();

    // Changing Master must FAIL and preserve the old Master salt/verifier!
    let res = engine
        .change_master_passphrase("master-old".into(), "master-new".into())
        .await;
    assert!(
        res.is_err(),
        "Change master must fail when vault file is missing"
    );
    assert!(
        engine
            .unlock_privacy_session("master-old".into())
            .await
            .is_ok(),
        "Old master must still work after aborted rotation"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn scenario2_reset_master_aborts_if_unlock_fails() {
    let (base, paths) = make_test_paths("s2");
    let engine = DownloadEngine::new(&paths).unwrap();
    engine
        .set_privacy_mode(PrivacyMode::VaultEncrypted, "master-keep".into(), false)
        .await
        .unwrap();

    let db = Database::open(&paths.db_path).unwrap();
    let settings = engine.get_settings().await;
    let key = catchyall_core::vault::verify_master_passphrase(
        "master-keep",
        settings.privacy.master_salt.as_deref().unwrap(),
        settings.privacy.master_verifier.as_deref().unwrap(),
    )
    .unwrap();
    let (nonce_hex, meta_cipher_hex) = encrypt_metadata(
        &key,
        &VaultMetadata {
            original_filename: "offline.bin".into(),
        },
    )
    .unwrap();
    db.insert_vault_item(&VaultRecord {
        id: Uuid::new_v4(),
        vault_path: base.join("unmounted/ca_offline.cachyvault"),
        dest_dir: base.join("unmounted"),
        size_bytes: 999,
        content_encrypted: true,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex,
        meta_cipher_hex,
        created_at: 0,
    })
    .unwrap();

    // Reset must FAIL and NEVER wipe master_salt/master_verifier!
    let res = engine
        .reset_master_passphrase("master-keep".into(), true)
        .await;
    assert!(
        res.is_err(),
        "Reset master must fail if any item could not be unlocked"
    );
    let after = engine.get_settings().await;
    assert!(
        after.privacy.master_salt.is_some(),
        "Master salt must NOT be deleted when vault items remain"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn scenario4_crash_recovery_deferred_when_drive_disconnected() {
    let (base, paths) = make_test_paths("s4");
    let drive_dir = base.join("external_drive");
    let drive_offline = base.join("external_drive_offline");
    std::fs::create_dir_all(&drive_dir).unwrap();

    let db = Database::open(&paths.db_path).unwrap();
    let mut settings = db.load_settings(&paths).unwrap();
    let (new_salt, new_ver, new_key) = init_master_passphrase("new-master").unwrap();
    settings.privacy.mode = PrivacyMode::VaultEncrypted;
    settings.privacy.master_salt = Some(new_salt);
    settings.privacy.master_verifier = Some(new_ver);
    settings.privacy.pbkdf2_iterations = Some(catchyall_core::vault::PBKDF2_ITERATIONS_OWASP);

    let vault_path = drive_dir.join("ca_ext.cachyvault");
    let reenc_path = vault_path.with_extension("cachyvault.reenc");
    std::fs::write(&vault_path, b"OLD_ENCRYPTED_DATA").unwrap();
    std::fs::write(&reenc_path, b"NEW_COMMITTED_ENCRYPTED_DATA").unwrap();

    let (nonce_hex, meta_cipher_hex) = encrypt_metadata(
        &new_key,
        &VaultMetadata {
            original_filename: "ext.bin".into(),
        },
    )
    .unwrap();
    let item = VaultRecord {
        id: Uuid::new_v4(),
        vault_path: vault_path.clone(),
        dest_dir: drive_dir.clone(),
        size_bytes: 28,
        content_encrypted: true,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex,
        meta_cipher_hex,
        created_at: 0,
    };
    db.insert_vault_item(&item).unwrap();
    db.commit_master_rotation(
        &settings,
        &[item],
        &[(reenc_path.clone(), vault_path.clone())],
    )
    .unwrap();
    drop(db);

    // Simulate drive disconnected during boot #1
    std::fs::rename(&drive_dir, &drive_offline).unwrap();
    let engine1 = DownloadEngine::new(&paths).unwrap();
    drop(engine1);

    // Reconnect drive before boot #2: journal entry must still exist and finalize cleanly!
    std::fs::rename(&drive_offline, &drive_dir).unwrap();
    let _engine2 = DownloadEngine::new(&paths).unwrap();
    assert!(!reenc_path.exists(), "Committed .reenc should be renamed");
    assert_eq!(
        std::fs::read(&vault_path).unwrap(),
        b"NEW_COMMITTED_ENCRYPTED_DATA",
        "Vault file must contain the committed new ciphertext"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn scenario5_and_6_unlock_with_skip_policy_never_overwrites_or_loses_data() {
    let (base, paths) = make_test_paths("s56");
    let dest = paths.default_download_dir.clone();
    let engine = DownloadEngine::new(&paths).unwrap();

    // Configure ConflictPolicy::Skip
    let mut s = engine.get_settings().await;
    s.conflict_policy = ConflictPolicy::Skip;
    engine.update_settings(s).await.unwrap();
    engine
        .set_privacy_mode(PrivacyMode::VaultEncrypted, "master-skip".into(), false)
        .await
        .unwrap();

    let db = Database::open(&paths.db_path).unwrap();
    let settings = engine.get_settings().await;
    let key = catchyall_core::vault::verify_master_passphrase(
        "master-skip",
        settings.privacy.master_salt.as_deref().unwrap(),
        settings.privacy.master_verifier.as_deref().unwrap(),
    )
    .unwrap();

    // Scenario 5: Encrypted vault item with colliding existing file
    let existing_enc = dest.join("doc.pdf");
    std::fs::write(&existing_enc, b"EXISTING_DOC_CONTENT").unwrap();
    let plain_src = base.join("new_doc.pdf");
    std::fs::write(&plain_src, b"VAULT_ENC_DOC_CONTENT").unwrap();
    let vault_enc = dest.join("ca_enc5.cachyvault");
    encrypt_file_streaming(&plain_src, &vault_enc, &key, false, &[0u8; 16]).unwrap();
    let (n5, c5) = encrypt_metadata(
        &key,
        &VaultMetadata {
            original_filename: "doc.pdf".into(),
        },
    )
    .unwrap();
    let id5 = Uuid::new_v4();
    db.insert_vault_item(&VaultRecord {
        id: id5,
        vault_path: vault_enc,
        dest_dir: dest.clone(),
        size_bytes: 21,
        content_encrypted: true,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex: n5,
        meta_cipher_hex: c5,
        created_at: 0,
    })
    .unwrap();

    let unlocked5 = engine.unlock_vault_item(id5, None).await.unwrap();
    assert_ne!(unlocked5, existing_enc);
    assert_eq!(
        std::fs::read(&existing_enc).unwrap(),
        b"EXISTING_DOC_CONTENT"
    );
    assert_eq!(std::fs::read(&unlocked5).unwrap(), b"VAULT_ENC_DOC_CONTENT");

    // Scenario 6: VaultNames (.dat) item with colliding existing file
    let existing_dat = dest.join("notes.txt");
    std::fs::write(&existing_dat, b"EXISTING_NOTES").unwrap();
    let vault_dat = dest.join("ca_dat6.dat");
    std::fs::write(&vault_dat, b"VAULT_NOTES_CONTENT").unwrap();
    let (n6, c6) = encrypt_metadata(
        &key,
        &VaultMetadata {
            original_filename: "notes.txt".into(),
        },
    )
    .unwrap();
    let id6 = Uuid::new_v4();
    db.insert_vault_item(&VaultRecord {
        id: id6,
        vault_path: vault_dat,
        dest_dir: dest.clone(),
        size_bytes: 19,
        content_encrypted: false,
        uses_file_password: false,
        salt_hex: None,
        nonce_hex: n6,
        meta_cipher_hex: c6,
        created_at: 0,
    })
    .unwrap();

    let unlocked6 = engine.unlock_vault_item(id6, None).await.unwrap();
    assert_ne!(unlocked6, existing_dat);
    assert_eq!(std::fs::read(&existing_dat).unwrap(), b"EXISTING_NOTES");
    assert_eq!(std::fs::read(&unlocked6).unwrap(), b"VAULT_NOTES_CONTENT");

    let _ = std::fs::remove_dir_all(&base);
}
