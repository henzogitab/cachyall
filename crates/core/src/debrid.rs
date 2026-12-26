use crate::i18n::t;
use crate::models::{DebridConfig, DebridProvider};
use crate::tr;
use anyhow::{Context, Result, anyhow};
use reqwest::Client;
use serde_json::Value;
use url::Url;

#[derive(Debug, Clone)]
pub struct DebridUnlocked {
    pub download_url: String,
    pub filename: Option<String>,
    pub filesize: Option<u64>,
}

/// Returns true if the URL belongs to a known filehoster commonly unlocked via Debrid services.
pub fn is_filehoster_url(raw_url: &str) -> bool {
    let Ok(parsed) = Url::parse(raw_url) else {
        return false;
    };
    let Some(host) = parsed.host_str().map(|h| h.to_ascii_lowercase()) else {
        return false;
    };

    const FILEHOSTERS: &[&str] = &[
        "rapidgator.net",
        "rg.to",
        "1fichier.com",
        "mega.nz",
        "mega.co.nz",
        "mediafire.com",
        "turbobit.net",
        "nitroflare.com",
        "uploaded.net",
        "ul.to",
        "katfile.com",
        "ddownload.com",
        "fikper.com",
        "hexupload.net",
        "pixeldrain.com",
        "gofile.io",
        "filefactory.com",
        "mexashare.com",
        "send.cm",
        "userscloud.com",
        "clicknupload.click",
        "mixdrop.co",
        "streamtape.com",
        "doodstream.com",
        "krakenfiles.com",
        "uploadgig.com",
        "alfafile.net",
        "hitfile.net",
        "keep2share.cc",
        "k2s.cc",
    ];

    FILEHOSTERS
        .iter()
        .any(|h| host == *h || host.ends_with(&format!(".{h}")))
}

async fn read_json(resp: reqwest::Response) -> Result<Value> {
    let text = resp.text().await?;
    serde_json::from_str(&text).context("Invalid JSON response from Debrid API")
}

/// Attempts to unrestrict a filehoster link via the configured Debrid provider's official REST API.
pub async fn unrestrict_link(
    client: &Client,
    cfg: &DebridConfig,
    raw_url: &str,
) -> Result<Option<DebridUnlocked>> {
    let key = cfg.api_key.trim();
    if cfg.provider == DebridProvider::None {
        return Ok(None);
    }
    if cfg.provider != DebridProvider::Custom && key.is_empty() {
        return Ok(None);
    }

    match cfg.provider {
        DebridProvider::None => Ok(None),
        DebridProvider::RealDebrid => unrestrict_real_debrid(client, key, raw_url).await.map(Some),
        DebridProvider::AllDebrid => unrestrict_all_debrid(client, key, raw_url).await.map(Some),
        DebridProvider::Premiumize => unrestrict_premiumize(client, key, raw_url).await.map(Some),
        DebridProvider::DebridLink => unrestrict_debrid_link(client, key, raw_url).await.map(Some),
        DebridProvider::TorBox => unrestrict_torbox(client, key, raw_url).await.map(Some),
        DebridProvider::Offcloud => unrestrict_offcloud(client, key, raw_url).await.map(Some),
        DebridProvider::WorldDebrid => unrestrict_world_debrid(client, key, raw_url)
            .await
            .map(Some),
        DebridProvider::LinkSnappy => unrestrict_linksnappy(client, key, raw_url).await.map(Some),
        DebridProvider::MegaDebrid => unrestrict_mega_debrid(client, key, raw_url).await.map(Some),
        DebridProvider::Deepbrid => unrestrict_deepbrid(client, key, raw_url).await.map(Some),
        DebridProvider::Custom => unrestrict_custom(client, cfg, raw_url).await.map(Some),
    }
}

/// Verifies the configured Debrid API key and returns a short account summary string.
pub async fn test_connection(client: &Client, cfg: &DebridConfig) -> Result<String> {
    let key = cfg.api_key.trim();
    if cfg.provider == DebridProvider::None {
        return Err(anyhow!(t(
            "Select a Debrid provider first",
            "Seleziona prima un provider Debrid"
        )));
    }
    if cfg.provider != DebridProvider::Custom && key.is_empty() {
        return Err(anyhow!(t("Enter your API key", "Inserisci la tua API Key")));
    }

    match cfg.provider {
        DebridProvider::None => Err(anyhow!(t(
            "No provider selected",
            "Nessun provider selezionato"
        ))),
        DebridProvider::RealDebrid => {
            let resp = client
                .get("https://api.real-debrid.com/rest/1.0/user")
                .bearer_auth(key)
                .send()
                .await
                .context(t(
                    "Connection to Real-Debrid failed",
                    "Connessione a Real-Debrid fallita",
                ))?;
            if !resp.status().is_success() {
                return Err(anyhow!("Real-Debrid HTTP {}", resp.status().as_u16()));
            }
            let val: Value = read_json(resp).await?;
            let user = val.get("username").and_then(|v| v.as_str()).unwrap_or("OK");
            let account_type = val.get("type").and_then(|v| v.as_str()).unwrap_or("active");
            Ok(format!("Real-Debrid OK: {user} ({account_type})"))
        }
        DebridProvider::AllDebrid => {
            let resp = client
                .get("https://api.alldebrid.com/v4/user")
                .query(&[("agent", "catchyall"), ("apikey", key)])
                .send()
                .await
                .context(t(
                    "Connection to AllDebrid failed",
                    "Connessione a AllDebrid fallita",
                ))?;
            let val: Value = read_json(resp).await?;
            if val.get("status").and_then(|v| v.as_str()) != Some("success") {
                let err = val
                    .pointer("/error/message")
                    .and_then(|v| v.as_str())
                    .unwrap_or(t("Invalid API key", "API key non valida"));
                return Err(anyhow!("AllDebrid: {err}"));
            }
            let user = val
                .pointer("/data/user/username")
                .and_then(|v| v.as_str())
                .unwrap_or("OK");
            let premium = val
                .pointer("/data/user/isPremium")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            Ok(format!(
                "AllDebrid OK: {user} ({})",
                if premium { "premium" } else { "free" }
            ))
        }
        DebridProvider::Premiumize => {
            let resp = client
                .get("https://www.premiumize.me/api/account/info")
                .query(&[("apikey", key)])
                .send()
                .await
                .context(t(
                    "Connection to Premiumize failed",
                    "Connessione a Premiumize fallita",
                ))?;
            let val: Value = read_json(resp).await?;
            if val.get("status").and_then(|v| v.as_str()) != Some("success") {
                let msg = val
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or(t("Invalid API key", "API key non valida"));
                return Err(anyhow!("Premiumize: {msg}"));
            }
            let cid = val
                .get("customer_id")
                .and_then(|v| v.as_str())
                .unwrap_or("active");
            Ok(format!("Premiumize OK (ID: {cid})"))
        }
        DebridProvider::DebridLink => {
            let resp = client
                .get("https://debrid-link.com/api/account/infos")
                .bearer_auth(key)
                .send()
                .await
                .context(t(
                    "Connection to Debrid-Link failed",
                    "Connessione a Debrid-Link fallita",
                ))?;
            let val: Value = read_json(resp).await?;
            if val.get("success").and_then(|v| v.as_bool()) != Some(true) {
                let err = val
                    .get("error")
                    .and_then(|v| v.as_str())
                    .unwrap_or(t("Invalid API key", "API key non valida"));
                return Err(anyhow!("Debrid-Link: {err}"));
            }
            let user = val
                .pointer("/value/username")
                .and_then(|v| v.as_str())
                .unwrap_or("OK");
            Ok(format!("Debrid-Link OK: {user}"))
        }
        DebridProvider::TorBox => {
            let resp = client
                .get("https://api.torbox.app/v1/api/user/me")
                .bearer_auth(key)
                .send()
                .await
                .context(t(
                    "Connection to TorBox failed",
                    "Connessione a TorBox fallita",
                ))?;
            if !resp.status().is_success() {
                return Err(anyhow!("TorBox HTTP {}", resp.status().as_u16()));
            }
            let val: Value = read_json(resp).await?;
            if val.get("success").and_then(|v| v.as_bool()) != Some(true) {
                let detail = val
                    .get("detail")
                    .and_then(|v| v.as_str())
                    .unwrap_or(t("Invalid API key", "API key non valida"));
                return Err(anyhow!("TorBox: {detail}"));
            }
            let email = val
                .pointer("/data/email")
                .and_then(|v| v.as_str())
                .unwrap_or("OK");
            Ok(format!("TorBox OK: {email}"))
        }
        DebridProvider::Offcloud => {
            let resp = client
                .get("https://offcloud.com/api/account/stats")
                .query(&[("key", key)])
                .send()
                .await
                .context(t(
                    "Connection to Offcloud failed",
                    "Connessione a Offcloud fallita",
                ))?;
            if !resp.status().is_success() {
                return Err(anyhow!("Offcloud HTTP {}", resp.status().as_u16()));
            }
            let val: Value = read_json(resp).await?;
            if let Some(err) = val.get("error").and_then(|v| v.as_str()) {
                return Err(anyhow!("Offcloud: {err}"));
            }
            Ok(t("Offcloud OK (connected)", "Offcloud OK (connesso)").into())
        }
        DebridProvider::WorldDebrid => Ok(t(
            "World-Debrid: API key saved (ready to unlock links)",
            "World-Debrid: API Key salvata (pronto allo sblocco link)",
        )
        .into()),
        DebridProvider::LinkSnappy => {
            let resp = client
                .get("https://linksnappy.com/api/USERDETAILS")
                .query(&[("apiKey", key)])
                .send()
                .await
                .context(t(
                    "Connection to LinkSnappy failed",
                    "Connessione a LinkSnappy fallita",
                ))?;
            let val: Value = read_json(resp).await?;
            if val.get("status").and_then(|v| v.as_str()) != Some("OK") {
                let err = val
                    .get("error")
                    .and_then(|v| v.as_str())
                    .unwrap_or(t("Invalid API key", "API key non valida"));
                return Err(anyhow!("LinkSnappy: {err}"));
            }
            let user = val
                .pointer("/return/username")
                .and_then(|v| v.as_str())
                .unwrap_or("OK");
            Ok(format!("LinkSnappy OK: {user}"))
        }
        DebridProvider::MegaDebrid => {
            let resp = client
                .get("https://www.mega-debrid.eu/api.php")
                .query(&[("action", "getUser"), ("token", key)])
                .send()
                .await
                .context(t(
                    "Connection to Mega-Debrid failed",
                    "Connessione a Mega-Debrid fallita",
                ))?;
            let val: Value = read_json(resp).await?;
            if val.get("response_code").and_then(|v| v.as_str()) != Some("ok") {
                let msg = val
                    .get("response_text")
                    .and_then(|v| v.as_str())
                    .unwrap_or(t("Invalid token", "Token non valido"));
                return Err(anyhow!("Mega-Debrid: {msg}"));
            }
            Ok(t("Mega-Debrid OK (connected)", "Mega-Debrid OK (connesso)").into())
        }
        DebridProvider::Deepbrid => Ok(t(
            "Deepbrid: API key saved (ready to unlock links)",
            "Deepbrid: API Key salvata (pronto allo sblocco link)",
        )
        .into()),
        DebridProvider::Custom => {
            let ep = cfg.custom_endpoint.trim();
            if ep.is_empty() {
                return Err(anyhow!(t(
                    "Enter the endpoint URL of your Debrid service",
                    "Inserisci l'Endpoint URL del tuo servizio Debrid"
                )));
            }
            if !ep.starts_with("https://") {
                return Err(anyhow!(t(
                    "For security, the custom Debrid endpoint must use https://",
                    "Per sicurezza l'Endpoint Debrid Custom deve usare https://"
                )));
            }
            Ok(tr!(
                "Custom Debrid configured ({} {})",
                "Custom Debrid configurato ({} {})",
                if cfg.custom_method.eq_ignore_ascii_case("GET") {
                    "GET"
                } else {
                    "POST"
                },
                ep
            ))
        }
    }
}

async fn unrestrict_real_debrid(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://api.real-debrid.com/rest/1.0/unrestrict/link")
        .bearer_auth(api_key)
        .form(&[("link", raw_url)])
        .send()
        .await
        .context("Real-Debrid unrestrict request failed")?;

    if !resp.status().is_success() {
        let code = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow!("Real-Debrid HTTP {code}: {body}"));
    }

    let val: Value = read_json(resp).await?;
    let download_url = val
        .get("download")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Real-Debrid response missing 'download' URL"))?
        .to_string();
    let filename = val
        .get("filename")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.get("filesize").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_all_debrid(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .get("https://api.alldebrid.com/v4/link/unlock")
        .query(&[
            ("agent", "catchyall"),
            ("apikey", api_key),
            ("link", raw_url),
        ])
        .send()
        .await
        .context("AllDebrid unlock request failed")?;

    let val: Value = read_json(resp).await?;
    if val.get("status").and_then(|v| v.as_str()) != Some("success") {
        let msg = val
            .pointer("/error/message")
            .and_then(|v| v.as_str())
            .unwrap_or("AllDebrid unlock failed");
        return Err(anyhow!("AllDebrid: {msg}"));
    }

    let download_url = val
        .pointer("/data/link")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("AllDebrid response missing 'data.link'"))?
        .to_string();
    let filename = val
        .pointer("/data/filename")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.pointer("/data/filesize").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_premiumize(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://www.premiumize.me/api/transfer/directdl")
        .query(&[("apikey", api_key)])
        .form(&[("src", raw_url)])
        .send()
        .await
        .context("Premiumize directdl request failed")?;

    let val: Value = read_json(resp).await?;
    if val.get("status").and_then(|v| v.as_str()) != Some("success") {
        let msg = val
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("Premiumize unlock failed");
        return Err(anyhow!("Premiumize: {msg}"));
    }

    let download_url = val
        .get("location")
        .and_then(|v| v.as_str())
        .or_else(|| val.pointer("/content/0/link").and_then(|v| v.as_str()))
        .ok_or_else(|| anyhow!("Premiumize response missing download URL"))?
        .to_string();
    let filename = val
        .get("filename")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.get("filesize").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_debrid_link(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://debrid-link.com/api/v2/downloader/add")
        .bearer_auth(api_key)
        .form(&[("url", raw_url)])
        .send()
        .await
        .context("Debrid-Link downloader/add failed")?;

    let val: Value = read_json(resp).await?;
    if val.get("success").and_then(|v| v.as_bool()) != Some(true) {
        let err = val
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Debrid-Link unlock failed");
        return Err(anyhow!("Debrid-Link: {err}"));
    }

    let download_url = val
        .pointer("/value/downloadUrl")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Debrid-Link response missing downloadUrl"))?
        .to_string();
    let filename = val
        .pointer("/value/name")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.pointer("/value/size").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_torbox(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://api.torbox.app/v1/api/webdl/createwebdownload")
        .bearer_auth(api_key)
        .form(&[("link", raw_url)])
        .send()
        .await
        .context("TorBox createwebdownload failed")?;

    let val: Value = read_json(resp).await?;
    if val.get("success").and_then(|v| v.as_bool()) != Some(true) {
        let detail = val
            .get("detail")
            .and_then(|v| v.as_str())
            .unwrap_or("TorBox webdl failed");
        return Err(anyhow!("TorBox: {detail}"));
    }

    let webdl_id = val
        .pointer("/data/webdownload_id")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| anyhow!("TorBox response missing webdownload_id"))?;

    let dl_resp = client
        .get("https://api.torbox.app/v1/api/webdl/requestdl")
        .query(&[
            ("token", api_key),
            ("web_id", &webdl_id.to_string()),
            ("zip_link", "false"),
        ])
        .send()
        .await
        .context("TorBox requestdl failed")?;

    let dl_val: Value = read_json(dl_resp).await?;
    let download_url = dl_val
        .get("data")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("TorBox download link not ready yet"))?
        .to_string();

    Ok(DebridUnlocked {
        download_url,
        filename: None,
        filesize: None,
    })
}

async fn unrestrict_offcloud(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://offcloud.com/api/cloud")
        .query(&[("key", api_key)])
        .form(&[("url", raw_url)])
        .send()
        .await
        .context("Offcloud cloud unlock failed")?;

    let val: Value = read_json(resp).await?;
    if let Some(err) = val.get("error").and_then(|v| v.as_str()) {
        return Err(anyhow!("Offcloud: {err}"));
    }

    let download_url = val
        .get("url")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Offcloud response missing 'url'"))?
        .to_string();
    let filename = val
        .get("fileName")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.get("fileSize").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_world_debrid(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://world-debrid.com/api/unrestrict")
        .bearer_auth(api_key)
        .form(&[("link", raw_url)])
        .send()
        .await
        .context("World-Debrid request failed")?;

    if !resp.status().is_success() {
        return Err(anyhow!("World-Debrid HTTP {}", resp.status().as_u16()));
    }
    let val: Value = read_json(resp).await?;
    let download_url = extract_json_string(&val, "download")
        .or_else(|| extract_json_string(&val, "link"))
        .or_else(|| extract_json_string(&val, "url"))
        .or_else(|| extract_json_string(&val, "data.link"))
        .or_else(|| extract_json_string(&val, "debridLink"))
        .ok_or_else(|| anyhow!("World-Debrid response missing download URL"))?;
    let filename = val
        .get("filename")
        .or_else(|| val.pointer("/data/filename"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val
        .get("filesize")
        .or_else(|| val.pointer("/data/filesize"))
        .and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_linksnappy(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let payload = serde_json::json!({ "link": raw_url }).to_string();
    let resp = client
        .post("https://linksnappy.com/api/linkgen")
        .form(&[("apiKey", api_key), ("genLinks", payload.as_str())])
        .send()
        .await
        .context("LinkSnappy linkgen failed")?;

    let val: Value = read_json(resp).await?;
    let download_url = val
        .pointer("/links/0/generated")
        .and_then(|v| v.as_str())
        .filter(|s| s.starts_with("http"))
        .ok_or_else(|| anyhow!("LinkSnappy did not return a generated link"))?
        .to_string();
    let filename = val
        .pointer("/links/0/filename")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.pointer("/links/0/filesize").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_mega_debrid(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://www.mega-debrid.eu/api.php")
        .query(&[("action", "getLink"), ("token", api_key)])
        .form(&[("link", raw_url)])
        .send()
        .await
        .context("Mega-Debrid getLink failed")?;

    let val: Value = read_json(resp).await?;
    if val.get("response_code").and_then(|v| v.as_str()) != Some("ok") {
        let msg = val
            .get("response_text")
            .and_then(|v| v.as_str())
            .unwrap_or("Mega-Debrid unlock failed");
        return Err(anyhow!("Mega-Debrid: {msg}"));
    }
    let download_url = val
        .get("debridLink")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Mega-Debrid response missing 'debridLink'"))?
        .to_string();
    let filename = val
        .get("filename")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.get("size").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_deepbrid(
    client: &Client,
    api_key: &str,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let resp = client
        .post("https://www.deepbrid.com/api/v1/link/generate")
        .bearer_auth(api_key)
        .form(&[("link", raw_url)])
        .send()
        .await
        .context("Deepbrid generate failed")?;

    if !resp.status().is_success() {
        return Err(anyhow!("Deepbrid HTTP {}", resp.status().as_u16()));
    }
    let val: Value = read_json(resp).await?;
    let download_url = extract_json_string(&val, "link")
        .or_else(|| extract_json_string(&val, "download"))
        .or_else(|| extract_json_string(&val, "data.link"))
        .ok_or_else(|| anyhow!("Deepbrid response missing download URL"))?;
    let filename = val
        .get("filename")
        .and_then(|v| v.as_str())
        .map(String::from);
    let filesize = val.get("filesize").and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

async fn unrestrict_custom(
    client: &Client,
    cfg: &DebridConfig,
    raw_url: &str,
) -> Result<DebridUnlocked> {
    let ep = cfg.custom_endpoint.trim();
    if ep.is_empty() {
        return Err(anyhow!("Custom Debrid endpoint is empty"));
    }
    if !ep.starts_with("https://") {
        return Err(anyhow!("Custom Debrid endpoint must use https://"));
    }

    let key = cfg.api_key.trim();
    let encoded_url: String = url::form_urlencoded::byte_serialize(raw_url.as_bytes()).collect();
    let has_url_placeholder = ep.contains("{url}");
    let resolved_url = ep.replace("{key}", key).replace("{url}", &encoded_url);

    let is_get = cfg.custom_method.trim().eq_ignore_ascii_case("GET");
    let mut req = if is_get {
        let mut r = client.get(&resolved_url);
        if !has_url_placeholder {
            r = r.query(&[("link", raw_url)]);
        }
        r
    } else {
        let mut r = client.post(&resolved_url);
        if !has_url_placeholder {
            r = r.form(&[("link", raw_url)]);
        }
        r
    };

    let auth_hdr = cfg.custom_auth_header.trim();
    if !auth_hdr.is_empty() {
        let resolved_hdr = auth_hdr.replace("{key}", key);
        if let Some((name, value)) = resolved_hdr.split_once(':') {
            req = req.header(name.trim(), value.trim());
        } else {
            req = req.header("Authorization", resolved_hdr);
        }
    }

    let resp = req.send().await.context("Custom Debrid request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!("Custom Debrid HTTP {}", resp.status().as_u16()));
    }

    let val: Value = read_json(resp).await?;

    let download_url = extract_json_string(&val, cfg.custom_json_path.trim())
        .or_else(|| extract_json_string(&val, "download"))
        .or_else(|| extract_json_string(&val, "link"))
        .or_else(|| extract_json_string(&val, "url"))
        .or_else(|| extract_json_string(&val, "debridLink"))
        .or_else(|| extract_json_string(&val, "data.link"))
        .or_else(|| extract_json_string(&val, "data.download"))
        .or_else(|| extract_json_string(&val, "data.url"))
        .or_else(|| extract_json_string(&val, "value.downloadUrl"))
        .ok_or_else(|| anyhow!("Custom Debrid JSON did not contain a download URL"))?;

    let filename = extract_json_string(&val, "filename")
        .or_else(|| extract_json_string(&val, "data.filename"))
        .or_else(|| extract_json_string(&val, "fileName"))
        .or_else(|| extract_json_string(&val, "name"));

    let filesize = val
        .get("filesize")
        .or_else(|| val.pointer("/data/filesize"))
        .or_else(|| val.get("fileSize"))
        .or_else(|| val.get("size"))
        .and_then(|v| v.as_u64());

    Ok(DebridUnlocked {
        download_url,
        filename,
        filesize,
    })
}

fn extract_json_string(val: &Value, dot_path: &str) -> Option<String> {
    if dot_path.is_empty() {
        return None;
    }
    let pointer = format!("/{}", dot_path.trim_start_matches('/').replace('.', "/"));
    val.pointer(&pointer)
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
}
