//! "Follow this link": periodic checks of channels, playlists and files, downloading only what is
//! new. To recognise it, a salted hash of each item already seen is kept, and nothing else.
use crate::config::validate_http_url;
use crate::engine::DownloadEngine;
use crate::i18n::t;
use crate::models::{
    AddDownloadParams, DaemonEvent, DownloadHeaders, DownloadKind, Follow, FollowKind, MediaMode,
    NewFollow, ProbeResult,
};
use crate::{gallery, vault, ytdlp};
use anyhow::{Result, anyhow};
use chrono::Utc;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use url::Url;
use uuid::Uuid;

pub const MIN_INTERVAL_MINUTES: u32 = 15;
/// Entries read from a list sorted from the newest, and how many of them can count as news. The
/// margin keeps old entries that move up (because others were deleted) from looking new.
const FEED_ENTRIES: usize = 60;
const FEED_NEWS_WINDOW: usize = 30;
/// The same for the files of a gallery.
const GALLERY_ENTRIES: usize = 60;
const GALLERY_NEWS_WINDOW: usize = 40;
/// More news than this at once is suspicious (or a lot of data): added, but not started.
const MAX_AUTO_DOWNLOADS: usize = 10;
const LIST_TIMEOUT: Duration = Duration::from_secs(120);
const RETRY_WHEN_BLOCKED: Duration = Duration::from_secs(60);
/// Timers do not advance while the computer sleeps: never wait longer than this in one go.
const MAX_SLEEP: Duration = Duration::from_secs(600);

fn item_hash(follow: Uuid, key: &str) -> String {
    let mut data = follow.as_bytes().to_vec();
    data.extend_from_slice(key.as_bytes());
    vault::hex_encode(ring::digest::digest(&ring::digest::SHA256, &data).as_ref())
}

/// The home page of a YouTube channel is a list of tabs: go straight to the videos.
fn normalize_feed_url(raw: &str) -> String {
    let Ok(mut url) = Url::parse(raw.trim()) else {
        return raw.to_string();
    };
    let is_youtube = url
        .host_str()
        .is_some_and(|h| h == "youtube.com" || h.ends_with(".youtube.com"));
    let segments: Vec<&str> = url
        .path_segments()
        .map(|s| s.filter(|p| !p.is_empty()).collect())
        .unwrap_or_default();
    let is_channel_home = match segments.as_slice() {
        [handle] => handle.starts_with('@'),
        [.., "featured"] => true,
        [kind, _] => matches!(*kind, "channel" | "c" | "user"),
        _ => false,
    };
    if is_youtube && is_channel_home {
        let path = segments
            .iter()
            .filter(|s| **s != "featured")
            .copied()
            .collect::<Vec<_>>()
            .join("/");
        url.set_path(&format!("/{path}/videos"));
        url.set_query(None);
    }
    url.into()
}

/// Playlists usually grow at the end, so they have to be read in full; channels list the newest
/// entries first.
fn is_newest_first(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    !["list=", "/playlist", "/sets/", "/album/", "/showcase/"]
        .iter()
        .any(|p| lower.contains(p))
}

fn file_signature(p: &ProbeResult) -> Option<String> {
    let version = p
        .etag
        .clone()
        .or_else(|| p.last_modified.clone())
        .or_else(|| p.total_size.map(|s| s.to_string()))?;
    Some(format!("{version}|{}", p.total_size.unwrap_or(0)))
}

struct News {
    key: String,
    url: String,
    title: String,
    probe: Option<ProbeResult>,
}

struct Found {
    title: String,
    news: Vec<News>,
    /// Keys to remember without downloading.
    old: Vec<String>,
}

impl DownloadEngine {
    pub fn list_follows(&self) -> Result<Vec<Follow>> {
        self.db.list_follows()
    }

    fn emit_follows(&self) {
        if let Ok(items) = self.db.list_follows() {
            self.emit_event(DaemonEvent::FollowsUpdated { items });
        }
    }

    /// Starts following a link. What is there now is taken as already seen.
    pub async fn add_follow(&self, new: NewFollow) -> Result<Follow> {
        let is_gallery = new
            .media_options
            .as_ref()
            .is_some_and(|o| o.mode == MediaMode::Gallery);
        let url = if is_gallery {
            gallery::gallery_url(&new.url).unwrap_or_else(|| new.url.trim().to_string())
        } else {
            normalize_feed_url(&new.url)
        };
        let parsed = validate_http_url(&url)?;
        if !new.dest_dir.is_absolute() {
            return Err(anyhow!(t(
                "The destination folder is not valid",
                "La cartella di destinazione non è valida"
            )));
        }
        if self.db.list_follows()?.iter().any(|f| f.url == url) {
            return Err(anyhow!(t(
                "You already follow this link",
                "Segui già questo link"
            )));
        }
        let kind = if is_gallery || ytdlp::is_media_url(&url) {
            FollowKind::Media
        } else {
            match self.probe_url(&url, &DownloadHeaders::default()).await {
                Ok(p)
                    if !p
                        .content_type
                        .as_deref()
                        .unwrap_or("")
                        .starts_with("text/html") =>
                {
                    FollowKind::File
                }
                // A web page: yt-dlp knows many more sites than the ones listed in the app
                _ => FollowKind::Media,
            }
        };
        let mut follow = Follow {
            id: Uuid::new_v4(),
            title: parsed.host_str().unwrap_or("link").to_string(),
            url,
            kind,
            interval_minutes: new.interval_minutes.max(MIN_INTERVAL_MINUTES),
            dest_dir: new.dest_dir,
            media_options: new.media_options,
            auto_download: new.auto_download,
            paused: false,
            last_check: Some(Utc::now().timestamp_millis()),
            last_error: None,
            created_at: Utc::now().timestamp_millis(),
        };
        let found = self.look_for_news(&follow, &HashSet::new()).await?;
        follow.title = found.title;
        self.db.upsert_follow(&follow)?;
        let seen: Vec<String> = found
            .news
            .into_iter()
            .map(|n| n.key)
            .chain(found.old)
            .map(|k| item_hash(follow.id, &k))
            .collect();
        self.db.add_follow_seen(follow.id, &seen)?;
        self.emit_follows();
        self.follow_notify.notify_one();
        Ok(follow)
    }

    pub fn update_follow(
        &self,
        id: Uuid,
        interval_minutes: u32,
        auto_download: bool,
        paused: bool,
    ) -> Result<()> {
        let mut follow = self.follow(id)?;
        follow.interval_minutes = interval_minutes.max(MIN_INTERVAL_MINUTES);
        follow.auto_download = auto_download;
        follow.paused = paused;
        self.db.upsert_follow(&follow)?;
        self.emit_follows();
        self.follow_notify.notify_one();
        Ok(())
    }

    pub fn remove_follow(&self, id: Uuid) -> Result<()> {
        self.db.delete_follow(id)?;
        self.emit_follows();
        Ok(())
    }

    /// Checks as soon as possible, whatever the schedule.
    pub fn check_follow_now(&self, id: Uuid) -> Result<()> {
        let mut follow = self.follow(id)?;
        follow.last_check = None;
        follow.paused = false;
        self.db.upsert_follow(&follow)?;
        self.follow_notify.notify_one();
        Ok(())
    }

    fn follow(&self, id: Uuid) -> Result<Follow> {
        self.db
            .list_follows()?
            .into_iter()
            .find(|f| f.id == id)
            .ok_or_else(|| anyhow!(t("Followed link not found", "Link seguito non trovato")))
    }

    /// True while a check is running or can start right away.
    pub fn follows_busy(&self) -> bool {
        self.follow_checking.load(Ordering::SeqCst)
            || (self.network_block().is_none()
                && self.db.list_follows().is_ok_and(|f| {
                    f.iter()
                        .any(|f| f.due_in(Utc::now().timestamp_millis()) == Some(0))
                }))
    }

    pub(crate) async fn follow_loop(self: Arc<Self>) {
        loop {
            if self.stopped.load(Ordering::SeqCst) {
                return;
            }
            let now = Utc::now().timestamp_millis();
            let mut wait: Option<Duration> = None;
            let follows = self.db.list_follows().unwrap_or_default();
            for follow in follows {
                match follow.due_in(now) {
                    Some(0) if self.network_block().is_some() => {
                        wait = Some(wait.map_or(RETRY_WHEN_BLOCKED, |w| w.min(RETRY_WHEN_BLOCKED)));
                    }
                    Some(0) => {
                        self.follow_checking.store(true, Ordering::SeqCst);
                        self.check_follow(follow.id).await;
                        self.follow_checking.store(false, Ordering::SeqCst);
                        wait = Some(Duration::ZERO);
                    }
                    Some(ms) => {
                        let due = Duration::from_millis(ms).min(MAX_SLEEP);
                        wait = Some(wait.map_or(due, |w| w.min(due)));
                    }
                    None => {}
                }
            }
            match wait {
                Some(d) => {
                    tokio::select! {
                        () = tokio::time::sleep(d) => {}
                        () = self.follow_notify.notified() => {}
                    }
                }
                None => self.follow_notify.notified().await,
            }
        }
    }

    async fn check_follow(self: &Arc<Self>, id: Uuid) {
        let Ok(mut follow) = self.follow(id) else {
            return;
        };
        // Saved first: whatever goes wrong, the next attempt is one interval away
        follow.last_check = Some(Utc::now().timestamp_millis());
        let _ = self.db.upsert_follow(&follow);
        let result = self.download_news(&follow).await;

        // It may have been changed or removed meanwhile
        if let Ok(mut current) = self.follow(id) {
            current.last_error = result.err().map(|e| e.to_string());
            if let Some(e) = &current.last_error {
                tracing::warn!("Check of a followed link failed: {e}");
            }
            let _ = self.db.upsert_follow(&current);
        }
        self.emit_follows();
    }

    async fn download_news(self: &Arc<Self>, follow: &Follow) -> Result<()> {
        let seen = self.db.follow_seen(follow.id)?;
        let found = self.look_for_news(follow, &seen).await?;
        let old: Vec<String> = found.old.iter().map(|k| item_hash(follow.id, k)).collect();
        self.db.add_follow_seen(follow.id, &old)?;
        if found.news.is_empty() || self.follow(follow.id).is_err() {
            return Ok(());
        }

        // The images of a gallery are small, and a single post can have ten
        let limit = if follow.is_gallery() {
            GALLERY_NEWS_WINDOW
        } else {
            MAX_AUTO_DOWNLOADS
        };
        let start = follow.auto_download && found.news.len() <= limit;
        let mut titles = Vec::new();
        for item in found.news {
            self.add_download(AddDownloadParams {
                url: item.url,
                filename: Some(item.title.clone()),
                dest_dir: Some(follow.dest_dir.clone()),
                headers: DownloadHeaders {
                    // Some image sites refuse requests that do not come from their pages
                    referer: follow.is_gallery().then(|| follow.url.clone()),
                    ..Default::default()
                },
                start_immediately: start,
                probe: item.probe,
                confirmation_id: None,
                kind: match follow.kind {
                    FollowKind::Media if follow.is_gallery() => DownloadKind::Http,
                    FollowKind::Media => DownloadKind::Media,
                    FollowKind::File => DownloadKind::Http,
                },
                media_options: follow.media_options.clone(),
                expected_checksum: None,
                file_password: None,
                privacy: None,
            })
            .await?;
            self.db
                .add_follow_seen(follow.id, &[item_hash(follow.id, &item.key)])?;
            titles.push(item.title);
        }
        let settings = self.get_settings().await;
        self.emit_event(DaemonEvent::FollowNews {
            private: settings.privacy_for([follow.url.as_str()]) != crate::PrivacyMode::Off,
            source: follow.title.clone(),
            titles,
            started: start,
        });
        Ok(())
    }

    async fn look_for_news(&self, follow: &Follow, seen: &HashSet<String>) -> Result<Found> {
        let is_seen = |key: &str| seen.contains(&item_hash(follow.id, key));
        if follow.kind == FollowKind::File {
            let probe = self
                .probe_url(&follow.url, &DownloadHeaders::default())
                .await?;
            let key = file_signature(&probe).ok_or_else(|| {
                anyhow!(t(
                    "The server does not tell when this file changes",
                    "Il server non dice quando questo file cambia"
                ))
            })?;
            let title = probe.filename.clone();
            let news = if is_seen(&key) {
                Vec::new()
            } else {
                vec![News {
                    key,
                    url: follow.url.clone(),
                    title: title.clone(),
                    probe: Some(probe),
                }]
            };
            return Ok(Found {
                title,
                news,
                old: Vec::new(),
            });
        }

        let is_gallery = follow.is_gallery();
        let newest_first = is_gallery || is_newest_first(&follow.url);
        let options = follow.media_options.clone().unwrap_or_default();
        let feed = tokio::time::timeout(LIST_TIMEOUT, async {
            if is_gallery {
                self.list_gallery_feed(&follow.url, &options, GALLERY_ENTRIES)
                    .await
            } else {
                self.list_media_feed(&follow.url, newest_first.then_some(FEED_ENTRIES))
                    .await
            }
        })
        .await
        .map_err(|_| {
            anyhow!(t(
                "The site did not reply in time",
                "Il sito non ha risposto in tempo"
            ))
        })??;
        if feed.entries.is_empty() {
            return Err(anyhow!(t(
                "No content found: the address of a channel or a playlist is needed",
                "Nessun contenuto trovato: serve l'indirizzo di un canale o di una playlist"
            )));
        }
        let window = if is_gallery {
            GALLERY_NEWS_WINDOW
        } else if newest_first {
            FEED_NEWS_WINDOW
        } else {
            usize::MAX
        };
        let mut news = Vec::new();
        let mut old = Vec::new();
        for (i, e) in feed.entries.into_iter().enumerate() {
            // Announced, live or private: it will count as new once it can be downloaded
            if !e.available || is_seen(&e.key) {
                continue;
            }
            if i < window {
                news.push(News {
                    key: e.key,
                    url: e.url,
                    title: e.title,
                    probe: None,
                });
            } else {
                old.push(e.key);
            }
        }
        if newest_first {
            news.reverse();
        }
        Ok(Found {
            title: feed.title,
            news,
            old,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_home_becomes_its_videos() {
        for (from, to) in [
            (
                "https://www.youtube.com/@name",
                "https://www.youtube.com/@name/videos",
            ),
            (
                "https://youtube.com/@name/featured?x=1",
                "https://youtube.com/@name/videos",
            ),
            (
                "https://www.youtube.com/channel/UC123/",
                "https://www.youtube.com/channel/UC123/videos",
            ),
            (
                "https://www.youtube.com/@name/shorts",
                "https://www.youtube.com/@name/shorts",
            ),
            (
                "https://www.youtube.com/playlist?list=PL1",
                "https://www.youtube.com/playlist?list=PL1",
            ),
            ("https://vimeo.com/name", "https://vimeo.com/name"),
        ] {
            assert_eq!(normalize_feed_url(from), to);
        }
        assert!(is_newest_first("https://www.youtube.com/@name/videos"));
        assert!(!is_newest_first(
            "https://www.youtube.com/playlist?list=PL1"
        ));
    }

    #[test]
    fn hashes_differ_between_follows() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        assert_eq!(item_hash(a, "x"), item_hash(a, "x"));
        assert_ne!(item_hash(a, "x"), item_hash(b, "x"));
    }
}
