const NATIVE_HOST = "org.cachyall.host";
const RECENT_WINDOW_MS = 15_000;
const MIN_DIRECT_MEDIA_BYTES = 300 * 1024; // 300 KiB to ignore tiny media chunks/icons

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.create({
    id: "cachyall-download-link",
    title: "Scarica con CachyAll",
    contexts: ["link"]
  });
});

async function getConfig() {
  const data = await chrome.storage.local.get({
    enabled: true,
    pausedUntil: 0,
    minSizeMb: 0,
    excludedDomains: []
  });
  const tempPaused = Number(data.pausedUntil) > Date.now();
  return {
    enabled: Boolean(data.enabled) && !tempPaused,
    minSizeBytes: Math.max(0, Number(data.minSizeMb) || 0) * 1024 * 1024,
    excludedDomains: Array.isArray(data.excludedDomains) ? data.excludedDomains : []
  };
}

function isDomainExcluded(urlStr, excludedDomains) {
  try {
    const host = new URL(urlStr).hostname.toLowerCase();
    return excludedDomains.some((d) => {
      const dom = String(d).toLowerCase().trim();
      return dom && (host === dom || host.endsWith(`.${dom}`));
    });
  } catch {
    return false;
  }
}

async function getCookieHeader(url) {
  try {
    const cookies = await chrome.cookies.getAll({ url });
    if (!cookies || cookies.length === 0) return null;
    return cookies.map((c) => `${c.name}=${c.value}`).join("; ");
  } catch {
    return null;
  }
}

async function sendToCachyAll(payload) {
  try {
    const resp = await chrome.runtime.sendNativeMessage(NATIVE_HOST, {
      action: "intercept",
      payload
    });
    await chrome.storage.local.set({
      lastStatus: resp?.ok ? "ok" : "error",
      lastError: resp?.ok ? "" : (resp?.message || "Errore sconosciuto")
    });
    return resp;
  } catch (err) {
    const msg = err?.message || String(err);
    await chrome.storage.local.set({
      lastStatus: "error",
      lastError: msg
    });
    throw err;
  }
}

// ---- Video DownloadHelper-style passive media sniffer (Manifest V3 read-only webRequest) ----

function tabMediaKey(tabId) {
  return `media_tab_${tabId}`;
}

function classifyMediaResponse(url, headers) {
  const lowerUrl = url.toLowerCase();
  // Skip individual HLS/DASH segments and video hover previews
  if (
    lowerUrl.includes(".ts?") ||
    lowerUrl.endsWith(".ts") ||
    lowerUrl.includes(".m4s?") ||
    lowerUrl.endsWith(".m4s") ||
    lowerUrl.includes("/seg-") ||
    lowerUrl.includes("preview") ||
    lowerUrl.includes("thumb") ||
    lowerUrl.includes("videoplayback?") // YouTube raw chunks — handled via page URL + yt-dlp
  ) {
    return null;
  }

  let contentType = "";
  let contentLength = 0;
  for (const h of headers || []) {
    const name = (h.name || "").toLowerCase();
    if (name === "content-type") contentType = (h.value || "").toLowerCase();
    if (name === "content-length") contentLength = Number(h.value) || 0;
  }

  if (
    lowerUrl.includes(".m3u8") ||
    contentType.includes("application/vnd.apple.mpegurl") ||
    contentType.includes("application/x-mpegurl")
  ) {
    const isMaster =
      lowerUrl.includes("master.m3u8") ||
      lowerUrl.includes("manifest.m3u8") ||
      lowerUrl.includes("playlist.m3u8");
    return {
      kind: isMaster ? "HLS MASTER" : "HLS",
      priority: isMaster ? 1 : 2,
      size: contentLength || null
    };
  }

  if (lowerUrl.includes(".mpd") || contentType.includes("application/dash+xml")) {
    return { kind: "DASH MASTER", priority: 1, size: contentLength || null };
  }

  const isVideo =
    contentType.startsWith("video/") ||
    lowerUrl.includes(".mp4") ||
    lowerUrl.includes(".webm") ||
    lowerUrl.includes(".mkv");
  const isAudio =
    contentType.startsWith("audio/") ||
    lowerUrl.includes(".mp3") ||
    lowerUrl.includes(".m4a") ||
    lowerUrl.includes(".opus");

  if (isVideo || isAudio) {
    if (contentLength > 0 && contentLength < MIN_DIRECT_MEDIA_BYTES) {
      return null;
    }
    return { kind: isVideo ? "VIDEO" : "AUDIO", priority: 3, size: contentLength || null };
  }

  return null;
}

function extractResolutionHint(url) {
  const m = url.match(/(?:^|[^0-9])(2160|1440|1080|720|480|360|240)p(?:[^a-z0-9]|$)/i);
  return m ? Number(m[1]) : null;
}

function formatDurationShort(totalSecs) {
  const s = Math.round(totalSecs);
  if (s <= 0) return "";
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  if (h > 0) return `${h}h${String(m).padStart(2, "0")}m`;
  if (m > 0) return `${m}m${String(sec).padStart(2, "0")}s`;
  return `${sec}s`;
}

async function inspectHlsManifest(url) {
  try {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 3000);
    const resp = await fetch(url, {
      credentials: "omit",
      signal: controller.signal
    });
    clearTimeout(timer);
    if (!resp.ok) return null;

    const text = (await resp.text()).slice(0, 64 * 1024);
    if (!text.includes("#EXTM3U")) return null;

    if (text.includes("#EXT-X-STREAM-INF")) {
      // Genuine HLS Master playlist! Parse max resolution if declared.
      let maxHeight = 0;
      const resMatches = text.matchAll(/RESOLUTION=\d+x(\d+)/gi);
      for (const m of resMatches) {
        const h = Number(m[1]);
        if (h > maxHeight) maxHeight = h;
      }
      return {
        isMaster: true,
        maxHeight: maxHeight || extractResolutionHint(url),
        durationSecs: null
      };
    }

    if (text.includes("#EXTINF:")) {
      // Single-quality media playlist: sum segment durations
      let totalSecs = 0;
      const durMatches = text.matchAll(/#EXTINF:([0-9.]+)/g);
      for (const m of durMatches) {
        totalSecs += Number(m[1]) || 0;
      }
      return {
        isMaster: false,
        maxHeight: extractResolutionHint(url),
        durationSecs: totalSecs > 0 ? totalSecs : null
      };
    }
  } catch {
    // Ignore CORS / network errors and keep URL-based classification
  }
  return null;
}

async function recordDetectedMedia(tabId, entry) {
  const key = tabMediaKey(tabId);
  const data = await chrome.storage.session.get({ [key]: [] });
  const list = Array.isArray(data[key]) ? data[key] : [];

  if (list.some((item) => item.url === entry.url)) {
    return;
  }

  list.unshift(entry);
  list.sort((a, b) => {
    const pa = a.priority || 9;
    const pb = b.priority || 9;
    if (pa !== pb) return pa - pb;
    const ha = a.maxHeight || 0;
    const hb = b.maxHeight || 0;
    if (ha !== hb) return hb - ha;
    return (b.durationSecs || 0) - (a.durationSecs || 0);
  });
  if (list.length > 20) {
    list.length = 20;
  }

  await chrome.storage.session.set({ [key]: list });
  try {
    await chrome.action.setBadgeBackgroundColor({ tabId, color: "#159a78" });
    await chrome.action.setBadgeText({ tabId, text: String(list.length) });
  } catch {
    // Tab may already be closed
  }
}

chrome.webRequest.onHeadersReceived.addListener(
  (details) => {
    if (details.tabId < 0 || !details.url) return;
    if (details.statusCode < 200 || details.statusCode >= 300) return;

    const match = classifyMediaResponse(details.url, details.responseHeaders);
    if (!match) return;

    (async () => {
      let kind = match.kind;
      let priority = match.priority;
      let maxHeight = extractResolutionHint(details.url);
      let durationSecs = null;

      if (kind.startsWith("HLS")) {
        const info = await inspectHlsManifest(details.url);
        if (info) {
          if (info.isMaster) {
            kind = info.maxHeight ? `HLS MASTER ${info.maxHeight}p` : "HLS MASTER";
            priority = 1;
            maxHeight = info.maxHeight;
          } else {
            const parts = ["HLS"];
            if (info.maxHeight) parts.push(`${info.maxHeight}p`);
            if (info.durationSecs) parts.push(formatDurationShort(info.durationSecs));
            kind = parts.join(" ");
            priority = info.durationSecs && info.durationSecs < 15 ? 4 : 2;
            maxHeight = info.maxHeight;
            durationSecs = info.durationSecs;
          }
        } else if (maxHeight && kind === "HLS") {
          kind = `HLS ${maxHeight}p`;
        }
      }

      let label = details.url;
      try {
        const u = new URL(details.url);
        const seg = u.pathname.split("/").filter(Boolean).pop();
        label = seg ? `${seg} (${u.hostname})` : u.hostname;
      } catch {}

      await recordDetectedMedia(details.tabId, {
        url: details.url,
        kind,
        priority,
        maxHeight,
        durationSecs,
        size: match.size,
        label,
        detectedAt: Date.now()
      });
    })();
  },
  { urls: ["http://*/*", "https://*/*"] },
  ["responseHeaders"]
);

chrome.tabs.onUpdated.addListener((tabId, changeInfo) => {
  if (changeInfo.url) {
    (async () => {
      await chrome.storage.session.remove(tabMediaKey(tabId));
      try {
        await chrome.action.setBadgeText({ tabId, text: "" });
      } catch {}
    })();
  }
});

chrome.tabs.onRemoved.addListener((tabId) => {
  chrome.storage.session.remove(tabMediaKey(tabId));
});

// ---- Standard download interception ----

chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
  const url = item.finalUrl || item.url || "";
  if (!url.startsWith("http://") && !url.startsWith("https://")) {
    suggest();
    return;
  }

  if (item.state !== "in_progress") {
    suggest();
    return;
  }
  if (item.startTime) {
    const startedAt = Date.parse(item.startTime);
    if (!Number.isNaN(startedAt) && Date.now() - startedAt > RECENT_WINDOW_MS) {
      suggest();
      return;
    }
  }

  (async () => {
    const cfg = await getConfig();
    if (!cfg.enabled || isDomainExcluded(url, cfg.excludedDomains)) {
      suggest();
      return;
    }

    if (cfg.minSizeBytes > 0 && item.totalBytes > 0 && item.totalBytes < cfg.minSizeBytes) {
      suggest();
      return;
    }

    const filename = item.filename ? item.filename.split(/[\\/]/).pop() : null;
    const totalBytes = item.totalBytes > 0 ? item.totalBytes : null;
    const cookie = await getCookieHeader(url);

    try {
      await sendToCachyAll({
        url,
        filename: filename || null,
        total_bytes: totalBytes,
        is_media: false,
        page_title: null,
        referer: item.referrer || null,
        user_agent: navigator.userAgent || null,
        cookie
      });
      // Cancel browser's native download only AFTER CachyAll confirmed receipt
      try {
        await chrome.downloads.cancel(item.id);
        await chrome.downloads.erase({ id: item.id });
      } catch {}
    } catch (err) {
      console.error("CachyAll native messaging failed, falling back to browser:", err);
      suggest();
    }
  })();

  return true;
});

chrome.contextMenus.onClicked.addListener((info) => {
  if (info.menuItemId !== "cachyall-download-link" || !info.linkUrl) {
    return;
  }
  (async () => {
    const url = info.linkUrl;
    if (!url.startsWith("http://") && !url.startsWith("https://")) {
      return;
    }
    const cookie = await getCookieHeader(url);
    try {
      await sendToCachyAll({
        url,
        filename: null,
        total_bytes: null,
        is_media: false,
        page_title: null,
        referer: info.pageUrl || null,
        user_agent: navigator.userAgent || null,
        cookie
      });
    } catch (err) {
      console.error("CachyAll context menu send failed:", err);
    }
  })();
});

// ---- Popup messaging ----

chrome.runtime.onMessage.addListener((message, _sender, sendResponse) => {
  if (message?.type === "ping_host") {
    (async () => {
      try {
        const resp = await chrome.runtime.sendNativeMessage(NATIVE_HOST, {
          action: "ping"
        });
        sendResponse({ ok: Boolean(resp?.ok), message: resp?.message || "Connesso" });
      } catch (err) {
        sendResponse({ ok: false, message: err?.message || String(err) });
      }
    })();
    return true;
  }

  if (message?.type === "get_tab_media") {
    (async () => {
      const key = tabMediaKey(message.tabId);
      const data = await chrome.storage.session.get({ [key]: [] });
      sendResponse({ items: Array.isArray(data[key]) ? data[key] : [] });
    })();
    return true;
  }

  if (message?.type === "send_media") {
    (async () => {
      try {
        const cookie = await getCookieHeader(message.url);
        const resp = await sendToCachyAll({
          url: message.url,
          filename: null,
          total_bytes: message.size || null,
          is_media: true,
          page_title: message.pageTitle || null,
          referer: message.referer || null,
          user_agent: navigator.userAgent || null,
          cookie
        });
        sendResponse({ ok: Boolean(resp?.ok), message: resp?.message || "Inviato a CachyAll" });
      } catch (err) {
        sendResponse({ ok: false, message: err?.message || String(err) });
      }
    })();
    return true;
  }

  return false;
});
