//! Metalink (RFC 5854 and the older version 3): a small file listing the servers that hold a copy
//! of a download, with its size and checksum.
use crate::config::validate_http_url;
use crate::engine::sanitize_filename;
use crate::i18n::t;
use crate::tr;
use anyhow::{Result, anyhow};
use roxmltree::{Document, Node};
use std::sync::Mutex;
use url::Url;

pub const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_MIRRORS: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetalinkFile {
    pub name: String,
    pub size: Option<u64>,
    /// `algorithm:hex`, as accepted by the checksum verification.
    pub checksum: Option<String>,
    /// Best server first.
    pub urls: Vec<String>,
}

pub fn is_metalink(url: &str, content_type: Option<&str>) -> bool {
    let by_type = content_type.is_some_and(|t| t.contains("metalink"));
    let by_name = Url::parse(url).is_ok_and(|u| {
        let path = u.path().to_ascii_lowercase();
        path.ends_with(".meta4") || path.ends_with(".metalink")
    });
    by_type || by_name
}

fn children<'a, 'i>(node: Node<'a, 'i>, name: &'a str) -> impl Iterator<Item = Node<'a, 'i>> {
    node.children()
        .filter(move |n| n.has_tag_name_ignoring_ns(name))
}

trait NameIgnoringNs {
    fn has_tag_name_ignoring_ns(&self, name: &str) -> bool;
}

impl NameIgnoringNs for Node<'_, '_> {
    fn has_tag_name_ignoring_ns(&self, name: &str) -> bool {
        self.is_element() && self.tag_name().name() == name
    }
}

/// Strongest supported checksum among `<hash type="...">` elements.
fn best_checksum<'a, 'i: 'a>(hashes: impl Iterator<Item = Node<'a, 'i>>) -> Option<String> {
    hashes
        .filter_map(|h| {
            let hex = h.text()?.trim().to_ascii_lowercase();
            let kind = h.attribute("type")?.to_ascii_lowercase().replace('-', "");
            let (rank, len) = match kind.as_str() {
                "sha512" => (3, 128),
                "sha256" => (2, 64),
                "md5" => (1, 32),
                _ => return None,
            };
            (hex.len() == len && hex.bytes().all(|b| b.is_ascii_hexdigit()))
                .then(|| (rank, format!("{kind}:{hex}")))
        })
        .max()
        .map(|(_, checksum)| checksum)
}

pub fn parse(xml: &str) -> Result<Vec<MetalinkFile>> {
    let doc = Document::parse(xml)
        .map_err(|e| anyhow!(tr!("Invalid Metalink: {e}", "Metalink non valido: {e}")))?;
    let root = doc.root_element();
    if root.tag_name().name() != "metalink" {
        return Err(anyhow!(t("Invalid Metalink", "Metalink non valido")));
    }
    // Version 3 has one more level
    let files = children(root, "files")
        .flat_map(|f| children(f, "file"))
        .chain(children(root, "file"));
    Ok(files
        .filter_map(|file| {
            let hashes = children(file, "verification")
                .flat_map(|v| children(v, "hash"))
                .chain(children(file, "hash"));
            let mut urls: Vec<(i64, String)> = children(file, "resources")
                .flat_map(|r| children(r, "url"))
                .chain(children(file, "url"))
                .filter_map(|u| {
                    let number = |name: &str| u.attribute(name)?.parse::<i64>().ok();
                    let order = number("priority")
                        .or_else(|| number("preference").map(|p| -p))
                        .unwrap_or(i64::MAX);
                    let address = u.text()?.trim();
                    validate_http_url(address).ok()?;
                    Some((order, address.to_string()))
                })
                .collect();
            urls.sort_by_key(|(order, _)| *order);
            let mut urls: Vec<String> = urls.into_iter().map(|(_, u)| u).collect();
            let mut seen = std::collections::HashSet::new();
            urls.retain(|u| seen.insert(u.clone()));
            urls.truncate(MAX_MIRRORS);
            // The name may contain folders: only the last part is used
            let name = file.attribute("name")?.rsplit('/').next()?;
            (!urls.is_empty()).then(|| MetalinkFile {
                name: sanitize_filename(name),
                size: children(file, "size")
                    .next()
                    .and_then(|s| s.text()?.trim().parse().ok()),
                checksum: best_checksum(hashes),
                urls,
            })
        })
        .collect())
}

/// The servers a download comes from. Connections are spread among them, and a server that fails
/// is only used again if the others are worse.
pub struct Sources {
    /// The first one is the main address.
    urls: Vec<String>,
    /// Failures and connections in use of each.
    state: Mutex<Vec<(u32, u32)>>,
}

impl Sources {
    pub fn new(main: &str, mirrors: &[String]) -> Self {
        let mut urls = vec![main.to_string()];
        urls.extend(mirrors.iter().filter(|m| *m != main).cloned());
        let state = Mutex::new(vec![(0, 0); urls.len()]);
        Self { urls, state }
    }

    pub fn count(&self) -> usize {
        self.urls.len()
    }

    /// Always followed by `release`.
    pub fn pick(&self) -> usize {
        let mut state = self.state.lock().unwrap();
        let best = (0..state.len()).min_by_key(|i| state[*i]).unwrap_or(0);
        state[best].1 += 1;
        best
    }

    pub fn release(&self, index: usize, failed: bool) {
        let mut state = self.state.lock().unwrap();
        state[index].1 -= 1;
        if failed {
            state[index].0 += 1;
        }
    }

    pub fn url(&self, index: usize) -> &str {
        &self.urls[index]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_both_versions() {
        let hash = "ab".repeat(32);
        let v4 = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <metalink xmlns="urn:ietf:params:xml:ns:metalink">
              <file name="../../iso/a.iso">
                <size>1000</size>
                <hash type="md5">{md5}</hash><hash type="sha-256">{hash}</hash>
                <pieces length="100" type="sha-1"><hash>00</hash></pieces>
                <url priority="2">https://two.example.com/a.iso</url>
                <url priority="1">https://one.example.com/a.iso</url>
                <url priority="1">ftp://tre.example.com/a.iso</url>
              </file>
            </metalink>"#,
            md5 = "0".repeat(32)
        );
        let v3 = format!(
            r#"<metalink version="3.0" xmlns="http://www.metalinker.org/"><files>
              <file name="a.iso"><size>1000</size>
                <verification><hash type="sha256">{hash}</hash></verification>
                <resources>
                  <url type="http" preference="10">https://two.example.com/a.iso</url>
                  <url type="http" preference="100">https://one.example.com/a.iso</url>
                </resources></file></files></metalink>"#
        );
        let expected = MetalinkFile {
            name: "a.iso".into(),
            size: Some(1000),
            checksum: Some(format!("sha256:{hash}")),
            urls: vec![
                "https://one.example.com/a.iso".into(),
                "https://two.example.com/a.iso".into(),
            ],
        };
        assert_eq!(parse(&v4).unwrap(), std::slice::from_ref(&expected));
        assert_eq!(parse(&v3).unwrap(), [expected]);
        assert!(parse("<html/>").is_err());
        assert!(parse("not xml").is_err());
    }

    #[test]
    fn a_failing_server_is_avoided() {
        let s = Sources::new("a", &["a".into(), "b".into()]);
        assert_eq!(s.count(), 2);
        let (first, second) = (s.pick(), s.pick());
        assert_ne!(first, second);
        s.release(first, true);
        s.release(second, false);
        for _ in 0..3 {
            assert_eq!(s.pick(), second);
        }
    }
}
