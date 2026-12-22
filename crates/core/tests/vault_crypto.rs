use cachyall_core::vault::{
    VaultMetadata, decrypt_file_streaming, decrypt_metadata, derive_key, encrypt_file_streaming,
    encrypt_metadata, init_master_passphrase, random_bytes, verify_master_passphrase,
};

#[test]
fn master_passphrase_and_metadata_roundtrip() {
    let (salt, verifier, key) = init_master_passphrase("super-segreta-2026").unwrap();
    let verified = verify_master_passphrase("super-segreta-2026", &salt, &verifier).unwrap();
    assert_eq!(key, verified);

    // Wrong passphrase must fail
    assert!(verify_master_passphrase("password-errata", &salt, &verifier).is_err());

    // Metadata encryption roundtrip
    let meta = VaultMetadata {
        original_filename: "documento_riservato_2026.pdf".into(),
    };
    let (nonce_hex, cipher_hex) = encrypt_metadata(&key, &meta).unwrap();
    let decoded = decrypt_metadata(&key, &nonce_hex, &cipher_hex).unwrap();
    assert_eq!(decoded.original_filename, meta.original_filename);

    // Wrong key must fail metadata decryption
    let wrong_salt: [u8; 16] = random_bytes().unwrap();
    let wrong_key = derive_key("altra-password", &wrong_salt);
    assert!(decrypt_metadata(&wrong_key, &nonce_hex, &cipher_hex).is_err());
}

#[test]
fn streaming_file_encryption_multichunk_and_tamper_detection() {
    let dir = std::env::temp_dir().join(format!("cachyall-vault-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

    // 210 KiB payload -> spans 4 chunks (3 x 64 KiB + 18 KiB)
    let mut payload = vec![0u8; 210 * 1024];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = (i.wrapping_mul(31) ^ (i >> 5)) as u8;
    }

    let plain_path = dir.join("source.bin");
    let vault_path = dir.join("ca_test.cachyvault");
    let restored_path = dir.join("restored.bin");
    let bad_path = dir.join("bad_restored.bin");

    std::fs::write(&plain_path, &payload).unwrap();

    let salt: [u8; 16] = random_bytes().unwrap();
    let key = derive_key("chiave-per-file-123", &salt);
    let wrong_key = derive_key("chiave-sbagliata", &salt);

    let enc_len = encrypt_file_streaming(&plain_path, &vault_path, &key, true, &salt).unwrap();
    assert_eq!(enc_len, payload.len() as u64);

    // Encrypted file must not contain plaintext
    let enc_bytes = std::fs::read(&vault_path).unwrap();
    assert!(enc_bytes.starts_with(b"CACHYVAULT01"));
    assert_ne!(&enc_bytes[37..100], &payload[..63]);

    // Wrong password must fail and remove partial output file
    assert!(decrypt_file_streaming(&vault_path, &bad_path, &wrong_key).is_err());
    assert!(!bad_path.exists());

    // Correct password restores exact original bytes
    let dec_len = decrypt_file_streaming(&vault_path, &restored_path, &key).unwrap();
    assert_eq!(dec_len, payload.len() as u64);
    let restored = std::fs::read(&restored_path).unwrap();
    assert_eq!(restored, payload);

    // Tampering a single byte in the encrypted file must fail authentication
    let mut tampered = enc_bytes.clone();
    let mid = tampered.len() / 2;
    tampered[mid] ^= 0x01;
    let tampered_path = dir.join("tampered.cachyvault");
    std::fs::write(&tampered_path, &tampered).unwrap();
    assert!(decrypt_file_streaming(&tampered_path, &bad_path, &key).is_err());
    assert!(!bad_path.exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn streaming_file_encryption_empty_file() {
    let dir = std::env::temp_dir().join(format!("cachyall-vault-empty-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

    let plain_path = dir.join("empty.txt");
    let vault_path = dir.join("empty.cachyvault");
    let restored_path = dir.join("restored_empty.txt");
    std::fs::write(&plain_path, b"").unwrap();

    let salt: [u8; 16] = random_bytes().unwrap();
    let key = derive_key("empty-test-key", &salt);
    assert_eq!(
        encrypt_file_streaming(&plain_path, &vault_path, &key, false, &salt).unwrap(),
        0
    );
    assert_eq!(
        decrypt_file_streaming(&vault_path, &restored_path, &key).unwrap(),
        0
    );
    assert_eq!(std::fs::read(&restored_path).unwrap().len(), 0);

    let _ = std::fs::remove_dir_all(&dir);
}
