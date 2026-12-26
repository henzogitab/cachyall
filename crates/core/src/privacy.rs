//! Which privacy mode a download gets: the one of its site, or else the one of all the others.
use crate::models::{PrivacyMode, Settings};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivacyRule {
    /// `example.com`, valid for `www.example.com` too.
    pub site: String,
    pub mode: PrivacyMode,
}

impl PrivacyMode {
    /// Are the files kept in the Vault once finished?
    pub fn uses_vault(self) -> bool {
        matches!(self, Self::VaultNames | Self::VaultEncrypted)
    }
}

/// `https://www.Example.com/page` and `*.example.com` are both `example.com`.
pub fn site_of(address: &str) -> Option<String> {
    let address = address.trim().to_ascii_lowercase();
    let address = address
        .split_once("://")
        .map_or(&*address, |(_, rest)| rest);
    let host = address.split(['/', '?', '#']).next()?;
    let host = host.rsplit('@').next()?.split(':').next()?;
    let host = host.trim_start_matches("*.").trim_start_matches("www.");
    let host = host.trim_matches('.');
    let is_valid = host.contains('.') || host == "localhost";
    let is_clean = host
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '_'));
    (is_valid && is_clean).then(|| host.to_string())
}

impl Settings {
    /// The rule for a file, from its address and from the page it was found in. The most precise
    /// site wins, then the most private mode.
    pub fn privacy_rule<'a>(
        &self,
        addresses: impl IntoIterator<Item = &'a str>,
    ) -> Option<PrivacyMode> {
        let sites: Vec<String> = addresses.into_iter().filter_map(site_of).collect();
        self.privacy_rules
            .iter()
            .filter(|rule| {
                sites.iter().any(|site| {
                    site.strip_suffix(rule.site.as_str())
                        .is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
                })
            })
            .max_by_key(|rule| (rule.site.len(), rule.mode as u8))
            .map(|rule| rule.mode)
    }

    pub fn privacy_for<'a>(&self, addresses: impl IntoIterator<Item = &'a str>) -> PrivacyMode {
        self.privacy_rule(addresses).unwrap_or(self.privacy.mode)
    }
}

/// Sites as they are compared, one rule each: the last one given.
pub fn clean_rules(rules: &mut Vec<PrivacyRule>) {
    let mut clean: Vec<PrivacyRule> = Vec::new();
    for rule in rules.drain(..) {
        if let Some(site) = site_of(&rule.site) {
            clean.retain(|r| r.site != site);
            clean.push(PrivacyRule { site, ..rule });
        }
    }
    *rules = clean;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sites_and_rules() {
        assert_eq!(
            site_of("https://www.Example.com:8080/a?b"),
            Some("example.com".into())
        );
        assert_eq!(site_of("*.example.com"), Some("example.com".into()));
        assert_eq!(site_of("not a site"), None);

        let dir = std::env::temp_dir().join(format!("catchyall-{}.db", uuid::Uuid::new_v4()));
        let db = crate::db::Database::open(&dir).unwrap();
        let mut s = db.load_settings(&crate::AppPaths::discover()).unwrap();
        let rule = |site: &str, mode| PrivacyRule {
            site: site.into(),
            mode,
        };
        s.privacy_rules = vec![
            rule("https://zoom.us/rec", PrivacyMode::VaultEncrypted),
            rule("public.zoom.us", PrivacyMode::Off),
            rule("nope", PrivacyMode::Discreet),
        ];
        clean_rules(&mut s.privacy_rules);
        assert_eq!(s.privacy_rules.len(), 2);
        s.privacy.mode = PrivacyMode::Discreet;
        let get = |a: &[&str]| s.privacy_for(a.iter().copied());
        assert_eq!(get(&["https://zoom.us/x"]), PrivacyMode::VaultEncrypted);
        assert_eq!(get(&["https://notzoom.us/x"]), PrivacyMode::Discreet);
        assert_eq!(get(&["https://a.public.zoom.us/x"]), PrivacyMode::Off);
        // Files often come from a server of their own: the page counts too
        assert_eq!(
            get(&["https://cdn.example.net/v.mp4", "https://app.zoom.us/rec"]),
            PrivacyMode::VaultEncrypted
        );
        std::fs::remove_file(&dir).unwrap();
    }
}
