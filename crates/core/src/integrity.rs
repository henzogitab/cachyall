//! Finds the checksum that many projects publish next to their files (`file.iso.sha256`,
//! `SHA256SUMS`...). It reveals corrupted or truncated downloads; it does not prove authenticity,
//! because whoever controls the server can replace both files.
use crate::engine::filename_from_url;
use futures_util::StreamExt;
use reqwest::Client;
use std::time::Duration;
use url::Url;

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_LIST_BYTES: usize = 1024 * 1024;

/// Kinds of files that are usually published together with a checksum. Anything else is not worth
/// the extra requests.
const CHECKED_EXTENSIONS: &[&str] = &[
    "iso", "img", "raw", "qcow2", "vmdk", "zst", "xz", "gz", "tgz", "bz2", "zip", "7z", "tar",
    "appimage", "deb", "rpm", "flatpak", "exe", "msi", "dmg", "apk", "jar", "run", "bin",
];

/// Tried in this order, one group at a time.
const SIDECAR_SUFFIXES: &[&str] = &[".sha256", ".sha256sum", ".sha512"];
const LIST_GROUPS: &[&[&str]] = &[
    &["SHA256SUMS", "sha256sums.txt", "SHA512SUMS"],
    &["SHA256SUMS.txt", "sha256sum.txt", "checksums.txt"],
];

/// The first address that can have a checksum beside it. Signed and dynamic links (with a query)
/// are skipped: that is where redirects such as GitHub's end up, so pass the original link first.
pub fn checkable_url<'a>(candidates: impl IntoIterator<Item = &'a str>) -> Option<Url> {
    candidates.into_iter().find_map(|raw| {
        let url = crate::config::validate_http_url(raw).ok()?;
        let name = filename_from_url(raw).to_ascii_lowercase();
        let (_, ext) = name.rsplit_once('.')?;
        (url.query().is_none() && !url.path().ends_with('/') && CHECKED_EXTENSIONS.contains(&ext))
            .then_some(url)
    })
}

fn is_hash(s: &str) -> bool {
    matches!(s.len(), 64 | 128) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn same_name(listed: &str, filename: &str) -> bool {
    listed.rsplit('/').next() == Some(filename)
}

/// Looks for `filename` in a checksum list, in GNU (`hash  name`) or BSD (`SHA256 (name) = hash`)
/// format. A file made of a single bare hash is accepted only if `sidecar`.
fn find_hash(list: &str, filename: &str, sidecar: bool) -> Option<String> {
    for line in list.lines().map(str::trim) {
        if let Some((head, hash)) = line.rsplit_once(") = ")
            && let Some((_, name)) = head.split_once(" (")
        {
            if is_hash(hash) && same_name(name, filename) {
                return Some(hash.to_ascii_lowercase());
            }
        } else if let Some((hash, name)) = line.split_once(char::is_whitespace)
            && is_hash(hash)
            && same_name(name.trim_start().trim_start_matches('*'), filename)
        {
            return Some(hash.to_ascii_lowercase());
        }
    }
    let only = list.trim();
    (sidecar && is_hash(only)).then(|| only.to_ascii_lowercase())
}

async fn fetch_list(client: &Client, url: Url) -> Option<String> {
    let resp = client.get(url).send().await.ok()?;
    if resp.status() != reqwest::StatusCode::OK {
        return None;
    }
    let mut body = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        body.extend_from_slice(&chunk.ok()?);
        if body.len() > MAX_LIST_BYTES {
            return None;
        }
    }
    String::from_utf8(body).ok()
}

/// Returns the published SHA-256 or SHA-512 (hex) of the file at `url`, if there is one.
/// No cookies or other credentials are sent.
pub async fn find_published_checksum(client: &Client, url: &Url) -> Option<String> {
    let filename = filename_from_url(url.as_str());
    let sidecars: Vec<Url> = SIDECAR_SUFFIXES
        .iter()
        .map(|suffix| {
            let mut u = url.clone();
            u.set_path(&format!("{}{suffix}", url.path()));
            u
        })
        .collect();
    let lists = LIST_GROUPS
        .iter()
        .map(|group| group.iter().filter_map(|n| url.join(n).ok()).collect());

    let search = async {
        for (sidecar, group) in std::iter::once((true, sidecars)).chain(lists.map(|g| (false, g))) {
            let found =
                futures_util::future::join_all(group.into_iter().map(|u| fetch_list(client, u)))
                    .await;
            if let Some(hash) = found
                .iter()
                .flatten()
                .find_map(|list| find_hash(list, &filename, sidecar))
            {
                return Some(hash);
            }
        }
        None
    };
    tokio::time::timeout(LOOKUP_TIMEOUT, search).await.ok()?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_usual_formats() {
        let (a, b) = ("a".repeat(64), "B".repeat(64));
        let gnu = format!("{a}  other.iso\n{b} *./out/arch.iso\n");
        assert_eq!(find_hash(&gnu, "arch.iso", false), Some(b.to_lowercase()));
        assert_eq!(find_hash(&gnu, "rch.iso", false), None);
        let bsd = format!("# comment\nSHA256 (fedora (1).iso) = {a}\n");
        assert_eq!(find_hash(&bsd, "fedora (1).iso", false), Some(a.clone()));
        assert_eq!(find_hash(&format!("{a}\n"), "x.iso", true), Some(a.clone()));
        assert_eq!(find_hash(&a, "x.iso", false), None);
        // A checksum for another version must not raise a false alarm
        assert_eq!(
            find_hash(&format!("{a}  x-2026.iso"), "latest.iso", true),
            None
        );
        assert_eq!(find_hash("<html>404</html>", "x.iso", true), None);
    }

    #[test]
    fn picks_the_original_link() {
        let signed = "https://cdn.example.com/blob/123?sig=abc&file=app.AppImage";
        let original = "https://github.com/a/b/releases/download/v1/app.AppImage";
        let got = checkable_url([signed, original]).unwrap();
        assert_eq!(got.as_str(), original);
        assert!(checkable_url([signed]).is_none());
        assert!(checkable_url(["https://example.com/doc.pdf"]).is_none());
        assert!(checkable_url(["https://example.com/iso/"]).is_none());
        assert!(checkable_url(["https://example.com"]).is_none());
    }
}
