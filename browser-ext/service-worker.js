const NATIVE_HOST = "org.cachyall.host";
const RECENT_WINDOW_MS = 15_000;
const MIN_DIRECT_MEDIA_BYTES = 300 * 1024; // 300 KiB to ignore tiny media chunks/icons
const MAX_GRABBED_LINKS = 1000; // Same limit as cachyall-host

const t = (key, ...args) => chrome.i18n.getMessage(key, args.map(String)) || key;
const isWeb = (url) => /^https?:\/\//i.test(url || "");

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

/** Cookies of the right session: a private window has its own. */
async function getCookieHeader(url, { cookieStoreId, incognito } = {}) {
  try {
    const query = { url };
    if (cookieStoreId) query.storeId = cookieStoreId;
    else if (incognito) query.storeId = "1";
    const cookies = await chrome.cookies.getAll(query);
    return cookies.map((c) => `${c.name}=${c.value}`).join("; ") || null;
  } catch {
    return null;
  }
}

// ---- Talking to CachyAll ----

/** Resolves only if CachyAll accepted the request. A failure stays visible on the icon. */
async function callHost(message) {
  try {
    const resp = await chrome.runtime.sendNativeMessage(NATIVE_HOST, message);
    if (!resp?.ok) {
      const text = resp?.message || t("unknownError");
      throw new Error(text.startsWith("Unknown action") ? t("updateApp") : text);
    }
    await chrome.storage.local.remove("lastError");
    await chrome.action.setBadgeText({ text: "" });
    return resp;
  } catch (err) {
    showFailure(err);
    throw err;
  }
}

/** `session` (a tab or a download) tells which cookies to use. */
async function sendDownload(url, session, payload) {
  return callHost({
    action: "intercept",
    payload: {
      url,
      original_url: null,
      filename: null,
      total_bytes: null,
      is_media: false,
      page_title: null,
      referer: null,
      user_agent: navigator.userAgent || null,
      cookie: await getCookieHeader(url, session),
      ...payload
    }
  });
}

/** Sends a video or audio of a page; without `url`, the page itself. */
function sendMedia(tab, url = tab.url, size = null) {
  return sendDownload(url, tab, {
    is_media: true,
    page_title: tab.title || null,
    referer: tab.url,
    total_bytes: size
  });
}

/** Runs in the page: links in it, or only the selected ones. */
function collectLinks(onlySelection) {
  const selection = getSelection();
  const urls = [...document.links]
    .filter((a) => !onlySelection || selection.containsNode(a, true))
    .map((a) => a.href);
  if (onlySelection) {
    urls.push(...(selection.toString().match(/https?:\/\/[^\s<>"']+/g) || []));
  }
  const here = location.href.split("#")[0];
  return [...new Set(urls.map((u) => String(u).split("#")[0]))].filter(
    (u) => /^https?:\/\//i.test(u) && u !== here
  );
}

/** Runs in a YouTube video page: address of the channel. */
function findChannel() {
  const link = document.querySelector(
    [
      "ytd-watch-metadata ytd-channel-name a[href]",
      "ytd-video-owner-renderer a[href^='/@']",
      "ytd-video-owner-renderer a[href^='/channel/']",
      "ytd-reel-video-renderer[is-active] a[href^='/@']",
      "reel-channel-bar-view-model a[href^='/@']",
      "ytm-slim-owner-renderer a[href]"
    ].join(", ")
  );
  return link ? link.href : null;
}

async function runInPage(tabId, func, args = [], frameId = 0) {
  const [result] = await chrome.scripting.executeScript({
    target: { tabId, frameIds: [frameId] },
    func,
    args
  });
  return result?.result;
}

/** Links to YouTube videos often drag along a whole playlist: keep the video only. */
function plainVideoLink(url) {
  const u = new URL(url);
  const id = u.searchParams.get("v");
  const isVideo = /(^|\.)youtube\.com$/.test(u.hostname) && u.pathname === "/watch" && id;
  return isVideo ? `https://www.youtube.com/watch?v=${id}` : url;
}

async function pageLinks(tabId, onlySelection = false, frameId = 0) {
  try {
    const links = (await runInPage(tabId, collectLinks, [onlySelection], frameId)) || [];
    return [...new Set(links.map(plainVideoLink))];
  } catch {
    return []; // Pages of the browser itself cannot be read
  }
}

/** What to follow from a page: from a YouTube video, its channel. */
async function followTarget(tab) {
  const u = new URL(tab.url);
  const isYouTube = /(^|\.)youtube\.com$/.test(u.hostname);
  if (isYouTube && /^\/(watch$|shorts\/|live\/)/.test(u.pathname)) {
    const channel = await runInPage(tab.id, findChannel).catch(() => null);
    if (!isWeb(channel)) throw new Error(t("noChannel"));
    return channel;
  }
  return tab.url;
}

const follow = (url) => callHost({ action: "follow", url });

async function grab(urls) {
  if (urls.length === 0) throw new Error(t("noLinks"));
  await callHost({ action: "grab", urls: urls.slice(0, MAX_GRABBED_LINKS) });
  return urls.length > MAX_GRABBED_LINKS
    ? t("sentLinksCut", MAX_GRABBED_LINKS, urls.length)
    : t("sentLinks", urls.length);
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

// One at a time: each update reads the list and writes it back
let mediaQueue = Promise.resolve();
function recordDetectedMedia(tabId, entry) {
  mediaQueue = mediaQueue.then(() => addDetectedMedia(tabId, entry)).catch(() => {});
  return mediaQueue;
}

async function addDetectedMedia(tabId, entry) {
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

// ---- Download interception ----

/** Hands a browser download over to CachyAll. False if the browser has to keep it. */
async function handOver(item) {
  const url = item.finalUrl || item.url || "";
  if (!isWeb(url)) return false;
  const cfg = await getConfig();
  if (!cfg.enabled || isDomainExcluded(url, cfg.excludedDomains)) return false;
  // The file may be hosted elsewhere: what counts is also the site it was asked from
  if (item.referrer && isDomainExcluded(item.referrer, cfg.excludedDomains)) return false;
  if (cfg.minSizeBytes > 0 && item.totalBytes > 0 && item.totalBytes < cfg.minSizeBytes) {
    return false;
  }
  try {
    await sendDownload(url, item, {
      original_url: item.url || null,
      filename: item.filename ? item.filename.split(/[\\/]/).pop() : null,
      total_bytes: item.totalBytes > 0 ? item.totalBytes : null,
      referer: item.referrer || null
    });
    return true;
  } catch (err) {
    console.warn("CachyAll did not take the download, the browser keeps it:", err);
    return false;
  }
}

/** Removes the browser's own copy, only after CachyAll has accepted the download. */
async function dropBrowserCopy(id) {
  try {
    await chrome.downloads.cancel(id);
  } catch {}
  try {
    await chrome.downloads.erase({ id });
  } catch {}
}

function isRecent(item) {
  const startedAt = Date.parse(item.startTime || "");
  return Number.isNaN(startedAt) || Date.now() - startedAt <= RECENT_WINDOW_MS;
}

if (chrome.downloads.onDeterminingFilename) {
  chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
    if (item.state !== "in_progress" || !isRecent(item)) {
      suggest();
      return;
    }
    handOver(item).then((taken) => (taken ? dropBrowserCopy(item.id) : suggest()));
    return true;
  });
} else {
  // Firefox: the download starts at once, so it is held while CachyAll replies
  chrome.downloads.onCreated.addListener(async (item) => {
    if (item.state !== "in_progress" || !isRecent(item) || !isWeb(item.url)) return;
    const held = await chrome.downloads.pause(item.id).then(
      () => true,
      () => false
    );
    if (await handOver(item)) {
      await dropBrowserCopy(item.id);
    } else if (held) {
      chrome.downloads.resume(item.id).catch(() => {});
    }
  });
}

// ---- Context menu and shortcut ----

const MENUS = [
  { id: "link", title: "menuLink", contexts: ["link"] },
  { id: "follow-link", title: "menuFollowLink", contexts: ["link"] },
  { id: "media", title: "menuMedia", contexts: ["image", "video", "audio"] },
  { id: "grab-selection", title: "menuGrabSelection", contexts: ["selection"] },
  { id: "page-video", title: "menuPageVideo", contexts: ["page", "video"] },
  { id: "follow-page", title: "menuFollowPage", contexts: ["page"] }
];

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.removeAll(() => {
    for (const { id, title, contexts } of MENUS) {
      chrome.contextMenus.create({
        id,
        title: t(title),
        contexts,
        documentUrlPatterns: ["http://*/*", "https://*/*"]
      });
    }
  });
});

async function onMenu(info, tab) {
  const referer = info.frameUrl || info.pageUrl || null;
  switch (info.menuItemId) {
    case "link":
      return isWeb(info.linkUrl) && sendDownload(info.linkUrl, tab, { referer });
    case "follow-link":
      return isWeb(info.linkUrl) && follow(info.linkUrl);
    case "media":
      // Players often use addresses that only exist inside the page: use the page itself
      return isWeb(info.srcUrl) ? sendDownload(info.srcUrl, tab, { referer }) : sendMedia(tab);
    case "grab-selection":
      return grab(await pageLinks(tab.id, true, info.frameId || 0));
    case "page-video":
      return sendMedia(tab);
    case "follow-page":
      return follow(await followTarget(tab));
  }
}

/** Failures without a panel to show them in: they stay on the icon. */
function showFailure(err) {
  console.warn("CachyAll:", err);
  chrome.storage.local.set({ lastError: err?.message || String(err) });
  chrome.action.setBadgeBackgroundColor({ color: "#c0392b" });
  chrome.action.setBadgeText({ text: "!" });
}

chrome.contextMenus.onClicked.addListener((info, tab) => {
  onMenu(info, tab).catch(showFailure);
});

chrome.commands?.onCommand.addListener(async (command) => {
  if (command !== "send-page") return;
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  if (isWeb(tab?.url)) sendMedia(tab).catch(showFailure);
});

// ---- Popup ----

const POPUP_ACTIONS = {
  async ping() {
    const resp = await chrome.runtime.sendNativeMessage(NATIVE_HOST, { action: "ping" });
    if (!resp?.ok) throw new Error(resp?.message || t("unknownError"));
  },
  async tab_info({ tab }) {
    const key = tabMediaKey(tab.id);
    const data = await chrome.storage.session.get({ [key]: [] });
    return { media: data[key], links: await pageLinks(tab.id) };
  },
  async media({ tab, url, size }) {
    await sendMedia(tab, url, size || null);
    return t("sentMedia");
  },
  async follow({ tab }) {
    await follow(await followTarget(tab));
    return t("sentFollow");
  },
  grab: ({ urls }) => grab(urls)
};

chrome.runtime.onMessage.addListener((message, _sender, sendResponse) => {
  const action = POPUP_ACTIONS[message?.type];
  if (!action) return false;
  Promise.resolve(action(message)).then(
    (value) => sendResponse({ ok: true, value }),
    (err) => sendResponse({ ok: false, message: err?.message || String(err) })
  );
  return true;
});
