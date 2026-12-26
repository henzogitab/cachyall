use crate::i18n::t;
use crate::tr;
use anyhow::{Context, Result, anyhow, bail};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::digest::{SHA256, digest};
use ring::pbkdf2::{self, PBKDF2_HMAC_SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::num::NonZeroU32;
use std::path::Path;

pub const PBKDF2_ITERATIONS_LEGACY: u32 = 200_000;
pub const PBKDF2_ITERATIONS_OWASP: u32 = 600_000;
const VAULT_MAGIC: &[u8; 12] = b"CACHYVAULT01";
const CHUNK_SIZE: usize = 64 * 1024; // 64 KiB streaming chunks
const TAG_LEN: usize = 16;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultMetadata {
    pub original_filename: String,
}

pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let rng = SystemRandom::new();
    let mut buf = [0u8; N];
    rng.fill(&mut buf)
        .map_err(|_| anyhow!("System CSPRNG failed"))?;
    Ok(buf)
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn hex_decode(s: &str) -> Result<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        bail!("Invalid hex length");
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = from_hex_digit(pair[0])?;
        let lo = from_hex_digit(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn from_hex_digit(b: u8) -> Result<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => bail!("Invalid hex character"),
    }
}

/// Read a keyfile and derive a passphrase string:
/// - For `.txt` files containing valid UTF-8 text: uses the first non-empty trimmed line.
/// - For any other file (`.key`, binary, image, random bytes, etc.): hashes the entire file with SHA-256.
pub fn passphrase_from_keyfile(path: &Path) -> Result<String> {
    let bytes = std::fs::read(path).with_context(|| {
        tr!(
            "Cannot read the key file {}",
            "Impossibile leggere il file chiave {}",
            path.display()
        )
    })?;
    if bytes.is_empty() {
        bail!(t("The key file is empty", "Il file chiave è vuoto"));
    }
    let is_txt = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("txt"));
    if is_txt && let Ok(text) = std::str::from_utf8(&bytes) {
        if let Some(first_line) = text.lines().map(str::trim).find(|l| !l.is_empty()) {
            return Ok(first_line.to_string());
        }
        bail!(t("The .txt file is empty", "Il file .txt è vuoto"));
    }
    let hash = digest(&SHA256, &bytes);
    Ok(format!("keyfile:{}", hex_encode(hash.as_ref())))
}

/// Derive a 256-bit AES key from a passphrase and 16-byte salt using PBKDF2-HMAC-SHA256.
pub fn derive_key(passphrase: &str, salt: &[u8; 16]) -> [u8; 32] {
    derive_key_with_iters(passphrase, salt, PBKDF2_ITERATIONS_OWASP)
}

pub fn derive_key_with_iters(passphrase: &str, salt: &[u8; 16], iterations: u32) -> [u8; 32] {
    let mut key = [0u8; 32];
    let iters = NonZeroU32::new(iterations.max(100_000)).unwrap();
    pbkdf2::derive(
        PBKDF2_HMAC_SHA256,
        iters,
        salt,
        passphrase.as_bytes(),
        &mut key,
    );
    key
}

/// Compute a non-reversible verifier for a derived master key (never stores key or passphrase).
fn compute_verifier(key: &[u8; 32]) -> [u8; 32] {
    let mut input = Vec::with_capacity(18 + 32);
    input.extend_from_slice(b"cachyall-verify-v1");
    input.extend_from_slice(key);
    let d = digest(&SHA256, &input);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

/// Initialize a new Master Passphrase: returns (salt_hex, verifier_hex, derived_key).
pub fn init_master_passphrase(passphrase: &str) -> Result<(String, String, [u8; 32])> {
    if passphrase.trim().is_empty() {
        bail!(t(
            "Passphrase cannot be empty",
            "La passphrase non può essere vuota"
        ));
    }
    let salt: [u8; 16] = random_bytes()?;
    let key = derive_key(passphrase, &salt);
    let verifier = compute_verifier(&key);
    Ok((hex_encode(&salt), hex_encode(&verifier), key))
}

/// Verify a Master Passphrase against stored salt & verifier; returns the derived 32-byte key if valid.
pub fn verify_master_passphrase(
    passphrase: &str,
    salt_hex: &str,
    verifier_hex: &str,
) -> Result<[u8; 32]> {
    verify_master_passphrase_with_iters(passphrase, salt_hex, verifier_hex, PBKDF2_ITERATIONS_OWASP)
}

pub fn verify_master_passphrase_with_iters(
    passphrase: &str,
    salt_hex: &str,
    verifier_hex: &str,
    iterations: u32,
) -> Result<[u8; 32]> {
    let salt_vec = hex_decode(salt_hex).context("Invalid master salt")?;
    let expected_vec = hex_decode(verifier_hex).context("Invalid master verifier")?;
    if salt_vec.len() != 16 || expected_vec.len() != 32 {
        bail!(t(
            "Corrupted master credentials",
            "Dati della Master Passphrase danneggiati"
        ));
    }
    let mut salt = [0u8; 16];
    salt.copy_from_slice(&salt_vec);
    let key = derive_key_with_iters(passphrase, &salt, iterations);
    let actual = compute_verifier(&key);
    let diff = actual
        .iter()
        .zip(expected_vec.iter())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b));
    if diff != 0 {
        bail!(t("Invalid passphrase", "Passphrase non valida"));
    }
    Ok(key)
}

/// Encrypt small metadata (like original filename JSON) with AES-256-GCM.
/// Returns (nonce_hex, ciphertext_hex).
pub fn encrypt_metadata(key: &[u8; 32], meta: &VaultMetadata) -> Result<(String, String)> {
    let plaintext = serde_json::to_vec(meta)?;
    let nonce_bytes: [u8; 12] = random_bytes()?;
    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| anyhow!("Invalid AES key"))?;
    let less_safe = LessSafeKey::new(unbound);
    let mut in_out = plaintext;
    less_safe
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce_bytes),
            Aad::from(b"cachyall-meta-v1"),
            &mut in_out,
        )
        .map_err(|_| anyhow!("Metadata encryption failed"))?;
    Ok((hex_encode(&nonce_bytes), hex_encode(&in_out)))
}

/// Decrypt VaultMetadata JSON with AES-256-GCM.
pub fn decrypt_metadata(
    key: &[u8; 32],
    nonce_hex: &str,
    cipher_hex: &str,
) -> Result<VaultMetadata> {
    let nonce_vec = hex_decode(nonce_hex).context("Invalid metadata nonce")?;
    if nonce_vec.len() != 12 {
        bail!("Invalid metadata nonce length");
    }
    let mut nonce_bytes = [0u8; 12];
    nonce_bytes.copy_from_slice(&nonce_vec);
    let mut in_out = hex_decode(cipher_hex).context("Invalid metadata ciphertext")?;

    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| anyhow!("Invalid AES key"))?;
    let less_safe = LessSafeKey::new(unbound);
    let plain = less_safe
        .open_in_place(
            Nonce::assume_unique_for_key(nonce_bytes),
            Aad::from(b"cachyall-meta-v1"),
            &mut in_out,
        )
        .map_err(|_| {
            anyhow!(t(
                "Decryption failed: wrong password or corrupted metadata",
                "Decifratura fallita: password errata o dati danneggiati"
            ))
        })?;
    let meta: VaultMetadata = serde_json::from_slice(plain)?;
    Ok(meta)
}

fn make_chunk_nonce(base_nonce: &[u8; 8], chunk_index: u32) -> [u8; 12] {
    let mut n = [0u8; 12];
    n[..8].copy_from_slice(base_nonce);
    n[8..].copy_from_slice(&chunk_index.to_be_bytes());
    n
}

fn make_chunk_aad(chunk_index: u32, is_final: bool) -> [u8; 5] {
    let mut aad = [0u8; 5];
    aad[..4].copy_from_slice(&chunk_index.to_be_bytes());
    aad[4] = if is_final { 1 } else { 0 };
    aad
}

/// Stream-encrypt a file in 64 KiB AES-256-GCM chunks to `dst`.
/// Uses constant ~64 KiB memory regardless of file size.
pub fn encrypt_file_streaming(
    src: &Path,
    dst: &Path,
    key: &[u8; 32],
    uses_file_password: bool,
    salt: &[u8; 16],
) -> Result<u64> {
    let base_nonce: [u8; 8] = random_bytes()?;
    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| anyhow!("Invalid AES key"))?;
    let less_safe = LessSafeKey::new(unbound);

    let in_file = File::open(src)
        .with_context(|| tr!("Failed to open {}", "Impossibile aprire {}", src.display()))?;
    let mut reader = BufReader::with_capacity(CHUNK_SIZE, in_file);

    let out_file = File::create(dst).with_context(|| {
        tr!(
            "Failed to create {}",
            "Impossibile creare {}",
            dst.display()
        )
    })?;
    let mut writer = BufWriter::with_capacity(CHUNK_SIZE + 64, out_file);

    // Header: magic (12) + flags (1) + salt (16) + base_nonce (8) = 37 bytes
    writer.write_all(VAULT_MAGIC)?;
    writer.write_all(&[if uses_file_password { 1u8 } else { 0u8 }])?;
    writer.write_all(salt)?;
    writer.write_all(&base_nonce)?;

    let mut read_buf = vec![0u8; CHUNK_SIZE];
    let mut next_buf = vec![0u8; CHUNK_SIZE];
    let mut cur_len = read_full_chunk(&mut reader, &mut read_buf)?;
    let mut chunk_index: u32 = 0;
    let mut total_plain: u64 = 0;

    if cur_len == 0 {
        // Empty file: write a single final empty chunk so authentication still holds
        let mut work = Vec::with_capacity(TAG_LEN);
        let nonce = make_chunk_nonce(&base_nonce, 0);
        let aad = make_chunk_aad(0, true);
        less_safe
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                &mut work,
            )
            .map_err(|_| anyhow!(t("Encryption failed", "Cifratura fallita")))?;
        writer.write_all(&0u32.to_be_bytes())?;
        writer.write_all(&work)?;
    } else {
        loop {
            let next_len = read_full_chunk(&mut reader, &mut next_buf)?;
            let is_final = next_len == 0;

            let mut work = Vec::with_capacity(cur_len + TAG_LEN);
            work.extend_from_slice(&read_buf[..cur_len]);
            let nonce = make_chunk_nonce(&base_nonce, chunk_index);
            let aad = make_chunk_aad(chunk_index, is_final);
            less_safe
                .seal_in_place_append_tag(
                    Nonce::assume_unique_for_key(nonce),
                    Aad::from(aad),
                    &mut work,
                )
                .map_err(|_| anyhow!("Chunk encryption failed"))?;

            writer.write_all(&(cur_len as u32).to_be_bytes())?;
            writer.write_all(&work)?;
            total_plain += cur_len as u64;

            if is_final {
                break;
            }
            chunk_index = chunk_index
                .checked_add(1)
                .ok_or_else(|| anyhow!("File exceeds maximum encrypted chunk count"))?;
            std::mem::swap(&mut read_buf, &mut next_buf);
            cur_len = next_len;
        }
    }

    writer.flush()?;
    let out_inner = writer
        .into_inner()
        .map_err(|e| anyhow!("Failed to flush encrypted vault file: {e}"))?;
    out_inner.sync_all()?;
    Ok(total_plain)
}

/// Does this file have the format of the Vault, and the size that `plain_bytes` give?
/// The first answer is `None` if it is not a Vault file at all.
pub fn encrypted_size_matches(path: &Path, plain_bytes: u64) -> Option<bool> {
    let mut magic = [0u8; VAULT_MAGIC.len()];
    let mut file = File::open(path).ok()?;
    file.read_exact(&mut magic).ok()?;
    if &magic != VAULT_MAGIC {
        return None;
    }
    let chunks = plain_bytes.div_ceil(CHUNK_SIZE as u64).max(1);
    let expected = 37 + plain_bytes + chunks * (4 + TAG_LEN as u64);
    Some(file.metadata().ok()?.len() == expected)
}

/// Stream-decrypt a `.cachyvault` file to `dst` safely via a temporary file + atomic rename.
/// Existing files at `dst` are never truncated or deleted if decryption fails.
pub fn decrypt_file_streaming(src: &Path, dst: &Path, key: &[u8; 32]) -> Result<u64> {
    let tmp_name = format!(
        ".{}.catchyall_dec_{}",
        dst.file_name().and_then(|n| n.to_str()).unwrap_or("vault"),
        uuid::Uuid::new_v4()
    );
    let tmp_path = dst
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(tmp_name);

    match decrypt_file_inner(src, &tmp_path, key) {
        Ok(bytes) => {
            if let Err(e) = std::fs::rename(&tmp_path, dst) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(e.into());
            }
            if let Some(parent) = dst.parent()
                && let Ok(dir) = File::open(parent)
            {
                let _ = dir.sync_all();
            }
            Ok(bytes)
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

fn decrypt_file_inner(src: &Path, dst: &Path, key: &[u8; 32]) -> Result<u64> {
    let in_file = File::open(src)
        .with_context(|| tr!("Failed to open {}", "Impossibile aprire {}", src.display()))?;
    let mut reader = BufReader::with_capacity(CHUNK_SIZE + 64, in_file);

    let mut header = [0u8; 37];
    reader.read_exact(&mut header).context(t(
        "Truncated vault header",
        "Il file del Vault è incompleto",
    ))?;
    if &header[..12] != VAULT_MAGIC {
        bail!(t(
            "Not a valid CatchyAll Vault file",
            "Non è un file Vault di CatchyAll valido"
        ));
    }
    let mut base_nonce = [0u8; 8];
    base_nonce.copy_from_slice(&header[29..37]);

    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| anyhow!("Invalid AES key"))?;
    let less_safe = LessSafeKey::new(unbound);

    let out_file = File::create(dst).with_context(|| {
        tr!(
            "Failed to create {}",
            "Impossibile creare {}",
            dst.display()
        )
    })?;
    let mut writer = BufWriter::with_capacity(CHUNK_SIZE, out_file);

    let mut chunk_index: u32 = 0;
    let mut total_plain: u64 = 0;
    let mut saw_final = false;

    loop {
        let mut len_buf = [0u8; 4];
        match reader.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let plain_len = u32::from_be_bytes(len_buf) as usize;
        if plain_len > CHUNK_SIZE {
            bail!("Invalid vault chunk size");
        }

        let mut cipher = vec![0u8; plain_len + TAG_LEN];
        reader
            .read_exact(&mut cipher)
            .context(t("Truncated vault chunk", "Il file del Vault è incompleto"))?;

        // Peek if there are more bytes to know if this is the final chunk
        let is_final = reader.fill_buf()?.is_empty();
        let nonce = make_chunk_nonce(&base_nonce, chunk_index);
        let aad = make_chunk_aad(chunk_index, is_final);

        let plain = less_safe
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                &mut cipher,
            )
            .map_err(|_| {
                anyhow!(t(
                    "Decryption failed: wrong password or corrupted vault file",
                    "Decifratura fallita: password errata o file del Vault danneggiato"
                ))
            })?;

        writer.write_all(plain)?;
        total_plain += plain.len() as u64;

        if is_final {
            saw_final = true;
            break;
        }
        chunk_index = chunk_index
            .checked_add(1)
            .ok_or_else(|| anyhow!("Chunk index overflow"))?;
    }

    if !saw_final {
        bail!(t(
            "Vault file was truncated before final chunk",
            "Il file del Vault è incompleto"
        ));
    }

    writer.flush()?;
    let out_inner = writer
        .into_inner()
        .map_err(|e| anyhow!("Failed to flush decrypted file: {e}"))?;
    out_inner.sync_all()?;
    Ok(total_plain)
}

/// Re-encrypts a `.cachyvault` file from `old_key` to `new_key` in streaming 64 KiB chunks in RAM.
/// Plaintext bytes NEVER touch the disk!
pub fn reencrypt_file_streaming(
    src: &Path,
    dst: &Path,
    old_key: &[u8; 32],
    new_key: &[u8; 32],
) -> Result<u64> {
    let res = reencrypt_file_inner(src, dst, old_key, new_key);
    if res.is_err() {
        let _ = std::fs::remove_file(dst);
    }
    res
}

fn reencrypt_file_inner(
    src: &Path,
    dst: &Path,
    old_key: &[u8; 32],
    new_key: &[u8; 32],
) -> Result<u64> {
    let in_file = File::open(src)
        .with_context(|| tr!("Failed to open {}", "Impossibile aprire {}", src.display()))?;
    let mut reader = BufReader::with_capacity(CHUNK_SIZE + 64, in_file);

    let mut header = [0u8; 37];
    reader.read_exact(&mut header).context(t(
        "Truncated vault header",
        "Il file del Vault è incompleto",
    ))?;
    if &header[..12] != VAULT_MAGIC {
        bail!(t(
            "Not a valid CatchyAll Vault file",
            "Non è un file Vault di CatchyAll valido"
        ));
    }
    let flags = header[12];
    let mut old_base_nonce = [0u8; 8];
    old_base_nonce.copy_from_slice(&header[29..37]);

    let new_base_nonce: [u8; 8] = random_bytes()?;
    let old_aead = LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, old_key).map_err(|_| anyhow!("Invalid old AES key"))?,
    );
    let new_aead = LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, new_key).map_err(|_| anyhow!("Invalid new AES key"))?,
    );

    let out_file = File::create(dst).with_context(|| {
        tr!(
            "Failed to create {}",
            "Impossibile creare {}",
            dst.display()
        )
    })?;
    let mut writer = BufWriter::with_capacity(CHUNK_SIZE + 64, out_file);

    writer.write_all(VAULT_MAGIC)?;
    writer.write_all(&[flags])?;
    writer.write_all(&[0u8; 16])?; // Master-encrypted salt unused
    writer.write_all(&new_base_nonce)?;

    let mut chunk_index: u32 = 0;
    let mut total_plain: u64 = 0;
    let mut saw_final = false;

    loop {
        let mut len_buf = [0u8; 4];
        match reader.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let plain_len = u32::from_be_bytes(len_buf) as usize;
        if plain_len > CHUNK_SIZE {
            bail!("Invalid vault chunk size");
        }

        let mut buf = vec![0u8; plain_len + TAG_LEN];
        reader
            .read_exact(&mut buf)
            .context(t("Truncated vault chunk", "Il file del Vault è incompleto"))?;

        let is_final = reader.fill_buf()?.is_empty();
        let aad = make_chunk_aad(chunk_index, is_final);

        let plain = old_aead
            .open_in_place(
                Nonce::assume_unique_for_key(make_chunk_nonce(&old_base_nonce, chunk_index)),
                Aad::from(aad),
                &mut buf,
            )
            .map_err(|_| {
                anyhow!(t(
                    "Re-encryption failed: wrong key or corrupted vault file",
                    "Nuova cifratura fallita: chiave errata o file del Vault danneggiato"
                ))
            })?;

        let mut work = Vec::with_capacity(plain.len() + TAG_LEN);
        work.extend_from_slice(plain);
        new_aead
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(make_chunk_nonce(&new_base_nonce, chunk_index)),
                Aad::from(aad),
                &mut work,
            )
            .map_err(|_| anyhow!("Chunk re-encryption failed"))?;

        writer.write_all(&(plain_len as u32).to_be_bytes())?;
        writer.write_all(&work)?;
        total_plain += plain_len as u64;

        if is_final {
            saw_final = true;
            break;
        }
        chunk_index = chunk_index
            .checked_add(1)
            .ok_or_else(|| anyhow!("Chunk index overflow"))?;
    }

    if !saw_final {
        bail!(t(
            "Vault file was truncated before final chunk",
            "Il file del Vault è incompleto"
        ));
    }

    writer.flush()?;
    let out_inner = writer
        .into_inner()
        .map_err(|e| anyhow!("Failed to flush re-encrypted vault file: {e}"))?;
    out_inner.sync_all()?;
    Ok(total_plain)
}

fn read_full_chunk<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = reader.read(&mut buf[filled..])?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}
