//! What the browser sent for a video is repeated, except what each request sets by itself.
use catchyall_core::BrowserInterceptPayload;

#[test]
fn only_useful_and_valid_headers_are_kept() {
    let payload: BrowserInterceptPayload = serde_json::from_value(serde_json::json!({
        "url": "https://cdn.example.net/v.m3u8",
        "filename": null,
        "referer": "https://player.example.org/",
        "user_agent": "Browser",
        "cookie": "a=secret",
        "headers": {
            "Origin": "https://player.example.org",
            "X-Token": "it's secret",
            "Range": "bytes=0-1",
            "Host": "example.com",
            "Cookie": "b=2",
            "If-None-Match": "x",
            "bad name": "x",
            "x-bad-value": "a\n--exec something",
        },
    }))
    .unwrap();
    let headers = payload.download_headers();
    let names: Vec<_> = headers.extra.keys().map(String::as_str).collect();
    assert_eq!(names, ["origin", "x-token"]);
    assert_eq!(
        headers.referer.as_deref(),
        Some("https://player.example.org/")
    );
    assert!(!format!("{headers:?}").contains("secret"));
}
