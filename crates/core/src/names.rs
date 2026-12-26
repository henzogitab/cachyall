//! Names for videos and audio found in a page: many sites call their files `_TPL_.av1.mp4`.
use crate::engine::filename_from_title;

/// Words that describe a file, not its content.
const TECHNICAL: &[&str] = &[
    "audio", "aac", "avc", "best", "click", "clip", "default", "download", "file", "fps", "full",
    "hevc", "high", "hls", "index", "low", "manifest", "master", "media", "medium", "mobile",
    "movie", "mpeg", "opus", "original", "output", "play", "player", "playlist", "preview",
    "quality", "scarica", "source", "stream", "tpl", "trailer", "video", "videos", "webm",
];

/// True if there is something to read: a long word, or two shorter ones.
fn is_readable(name: &str) -> bool {
    let words: Vec<&str> = name
        .split(|c: char| !c.is_alphabetic())
        .filter(|w| w.chars().count() >= 3)
        .filter(|w| !TECHNICAL.contains(&w.to_lowercase().as_str()))
        // Codes: `kXbTqZ`, `fghjk`
        .filter(|w| {
            let rest: String = w.chars().skip(1).collect();
            let one_case = rest == rest.to_lowercase() || *w == w.to_uppercase();
            let is_ascii = w.is_ascii();
            one_case && (!is_ascii || w.to_lowercase().contains(['a', 'e', 'i', 'o', 'u', 'y']))
        })
        .collect();
    words.len() >= 2 || words.iter().any(|w| w.chars().count() >= 6)
}

/// yt-dlp writes `youtube video #dQw4w9WgXcQ` when a site does not tell the title.
pub fn is_placeholder(title: &str) -> bool {
    title
        .split_once(" video #")
        .is_some_and(|(site, id)| !site.contains(' ') && !id.is_empty() && !id.contains(' '))
}

/// `720p`, if written somewhere.
fn quality(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .find(|w| {
            w.strip_suffix('p').is_some_and(|n| {
                (3..=4).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit())
            })
        })
        .map(String::from)
}

/// Best name (without extension) for a video or audio file: its own if it can be read, then the
/// text of its link, then the title of the page with the quality of the file.
pub fn media_name(stem: &str, url: &str, label: Option<&str>, title: Option<&str>) -> String {
    if is_readable(stem) {
        return stem.to_string();
    }
    let label = label.unwrap_or("").trim();
    if is_readable(label) {
        return filename_from_title(label);
    }
    let Some(title) = title.map(str::trim).filter(|t| !t.is_empty()) else {
        return stem.to_string();
    };
    let title = filename_from_title(title);
    match quality(label)
        .or_else(|| quality(stem))
        .or_else(|| quality(url))
    {
        Some(q) if !title.contains(&q) => format!("{title} {q}"),
        _ => title,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn titles_made_up_by_ytdlp() {
        assert!(is_placeholder("youtube video #dQw4w9WgXcQ"));
        assert!(!is_placeholder("My best video #12"));
        assert!(!is_placeholder("Lesson video #3 of 10"));
        assert!(!is_placeholder("Geografia 01"));
    }

    #[test]
    fn the_first_readable_name_wins() {
        let title = Some("A nice video");
        for (stem, label, expected) in [
            ("_TPL_.av1", None, "A nice video"),
            ("_TPL_.av1", Some("Download 720p"), "A nice video 720p"),
            ("1080p.h264", Some("MP4"), "A nice video 1080p"),
            ("a8f3c09b77", Some("Trip to the lake"), "Trip to the lake"),
            ("kXbTqZ_9", Some(""), "A nice video"),
            ("video-88", None, "A nice video"),
            (
                "big_buck_bunny_720p",
                Some("Scarica"),
                "big_buck_bunny_720p",
            ),
            ("Interstellar.2014", None, "Interstellar.2014"),
            ("Весна 2024", None, "A nice video"),
            ("Весенний лес", None, "Весенний лес"),
        ] {
            assert_eq!(media_name(stem, "https://e.com/x", label, title), expected);
        }
        assert_eq!(media_name("_TPL_", "https://e.com/x", None, None), "_TPL_");
        let url = "https://e.com/480p/_TPL_.mp4";
        assert_eq!(media_name("_TPL_", url, None, title), "A nice video 480p");
    }
}
