const NATIVE_HOST = "org.catchyall.host";
const RECENT_WINDOW_MS = 15_000;
const MIN_DIRECT_MEDIA_BYTES = 300 * 1024; // 300 KiB to ignore tiny media chunks/icons
const MAX_GRABBED_LINKS = 1000; // Same limit as catchyall-host

const t = (key, ...args) => chrome.i18n.getMessage(key, args.map(String)) || key;
const isStream = (url) => /\.(m3u8|mpd)$/i.test((url || "").split(/[?#]/)[0]);
const isWeb = (url) => /^https?:\/\//i.test(url || "");

/** What can be left to the browser, by type. */
const FILE_TYPES = {
  images: /^(jpe?g|jfif|png|gif|webp|avif|heic|bmp|tiff?|svg|ico)$/,
  documents: /^(pdf|epub|docx?|xlsx?|pptx?|od[tsp]|rtf|txt|csv|md)$/,
  media: /^(mp4|m4v|mkv|webm|avi|mov|mpe?g|mp3|flac|m4a|aac|ogg|opus|wav)$/,
  archives: /^(zip|7z|rar|tar|t?gz|t?bz2|t?xz|zst)$/
};
const MIME_TYPES = {
  images: /^image\//,
  documents: /^(application\/(pdf|epub|msword|rtf|vnd\.(ms-|oasis|openxml))|text\/(plain|csv))/,
  media: /^(video|audio)\//,
  archives: /^application\/(zip|gzip|zstd|vnd\.rar|x-(7z|rar|tar|gzip|bzip|xz|zip))/
};

const extensionOf = (name) => /\.([a-z0-9]{1,10})$/i.exec(name || "")?.[1].toLowerCase() || "";

/** Did the user ask to leave files of this type or size to the browser? */
function isLeftToBrowser(item, url, cfg) {
  const ext = extensionOf(item.filename) || extensionOf(new URL(url).pathname);
  // Only an index of what has to be downloaded: the browser would save a useless file
  if (isStream(url) || /^(m3u8|mpd|metalink|meta4)$/.test(ext)) return false;
  if (cfg.minSizeBytes > 0 && item.totalBytes > 0 && item.totalBytes <= cfg.minSizeBytes) {
    return true;
  }
  if (cfg.browserExtensions.includes(ext)) return true;
  const known = Object.keys(FILE_TYPES).some((type) => FILE_TYPES[type].test(ext));
  return cfg.browserTypes.some((type) =>
    known ? FILE_TYPES[type]?.test(ext) : MIME_TYPES[type]?.test(item.mime || "")
  );
}

async function getConfig() {
  const data = await chrome.storage.local.get({
    enabled: true,
    pausedUntil: 0,
    minSizeMb: 0,
    browserTypes: [],
    browserExtensions: [],
    excludedDomains: []
  });
  const tempPaused = Number(data.pausedUntil) > Date.now();
  return {
    enabled: Boolean(data.enabled) && !tempPaused,
    minSizeBytes: Math.max(0, Number(data.minSizeMb) || 0) * 1024 * 1024,
    browserTypes: data.browserTypes,
    browserExtensions: data.browserExtensions,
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

// ---- Talking to CatchyAll ----

/** Resolves only if CatchyAll accepted the request. A failure stays visible on the icon. */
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

/** Runs in the page: its title, without the name of the site. */
function readTitle() {
  const meta = (name) => document.querySelector(`meta[property="${name}"]`)?.content?.trim() || "";
  const plain = (text) => text.toLowerCase().replace(/[^\p{L}\p{N}]/gu, "");
  const site = [meta("og:site_name"), location.hostname, ...location.hostname.split(".")].map(plain);
  const isSite = (text) => site.includes(plain(text)) || !plain(text);

  let title = document.title.replace(/^\(\d+\+?\)\s*/, "").trim(); // "(3) Title": unread messages
  // On sites that change page without reloading it may still be the one of the page before, or
  // only "YouTube" if that was the home page
  const own = meta("og:title");
  if (own && !isSite(own) && (!title || title.toLowerCase().includes(own.toLowerCase()))) return own;

  const parts = /^(.+)\s[-–—|·•]\s([^-–—|·•]+)$/.exec(title); // "Title - YouTube"
  if (parts && isSite(parts[2])) title = parts[1].trim();
  if (title && !isSite(title)) return title;
  const headings = [...document.querySelectorAll("h1")].map((h) => h.innerText.trim());
  return headings.find((h) => h && !isSite(h)) || title || null;
}

async function pageTitle(tab) {
  const title = await runInPage(tab.id, readTitle).catch(() => null);
  return title || tab.title || null;
}

/** What a browser would send: to another site, only the site of the page. */
function refererFor(page, url) {
  if (!isWeb(page)) return null;
  const { origin } = new URL(page);
  return origin === new URL(url).origin ? page : `${origin}/`;
}

async function detectedMedia(tabId) {
  const key = tabMediaKey(tabId);
  const data = await chrome.storage.session.get({ [key]: [] });
  return data[key];
}

/**
 * Sends a video or audio; without `url`, the page itself. The player is often a page of another
 * site inside this one: what the browser sent for it is repeated as it was.
 */
async function sendMedia(tab, url = tab.url, size = null, page = tab.url) {
  const detected = await detectedMedia(tab.id);
  const title = await pageTitle(tab);
  const describe = async (address, request) => ({
    is_media: true,
    page_title: title,
    referer: refererFor(page, address),
    ...request,
    cookie: request?.cookie || (await getCookieHeader(address, tab))
  });
  const payload = await describe(url, detected.find((m) => m.url === url)?.request);
  const played = url === tab.url && detected[0];
  if (played) {
    payload.fallback = {
      url: played.url,
      user_agent: navigator.userAgent || null,
      ...(await describe(played.url, played.request))
    };
  }
  return sendDownload(url, tab, { ...payload, total_bytes: size });
}

/** Runs in the page: links in it, or only the selected ones, each with its text. */
function collectLinks(onlySelection) {
  const selection = getSelection();
  const labels = {};
  const urls = [...document.links]
    .filter((a) => !onlySelection || selection.containsNode(a, true))
    .map((a) => {
      const text = [a.download, a.innerText, a.title, a.ariaLabel, a.querySelector("img")?.alt];
      // The text of a preview is often only its length: "12:34"
      const label = text
        .map((s) => (s || "").replace(/\s+/g, " ").trim())
        .find((s) => s && !/^\d+(:\d\d)+( |$)/.test(s));
      const url = String(a.href).split("#")[0];
      if (label) labels[url] ||= label.slice(0, 150);
      return url;
    });
  if (onlySelection) {
    urls.push(...(selection.toString().match(/https?:\/\/[^\s<>"']+/g) || []));
  }
  const here = location.href.split("#")[0];
  const found = [...new Set(urls.map((u) => u.split("#")[0]))].filter(
    (u) => /^https?:\/\//i.test(u) && u !== here
  );
  return { urls: found, labels };
}

/** Runs in the page: images (in the largest size offered), videos and audio shown in it. */
function collectMedia() {
  const MIN_WIDTH = 150; // Leaves out icons and profile pictures
  const MIN_HEIGHT = 100;
  /** Largest entry of a `srcset`: "a.jpg 500w, b.jpg 1280w". */
  const largest = (srcset) =>
    [...(srcset || "").matchAll(/(\S+[^\s,])(?:\s+([\d.]+)[wx])?\s*(?:,|$)/g)]
      .map(([, url, size]) => ({ url, size: Number(size) || 1 }))
      .sort((a, b) => b.size - a.size)[0]?.url;
  const found = [];
  for (const img of document.images) {
    const box = img.getBoundingClientRect();
    const width = box.width || img.naturalWidth;
    const height = box.height || img.naturalHeight;
    if (width < MIN_WIDTH || height < MIN_HEIGHT) continue;
    const link = img.closest("a[href]")?.href;
    const isFull = /\.(jpe?g|png|gif|webp|avif)$/i.test((link || "").split(/[?#]/)[0]);
    found.push(isFull ? link : largest(img.srcset) || img.currentSrc || img.src);
  }
  for (const el of document.querySelectorAll("video, audio")) {
    found.push(el.currentSrc || el.src || el.querySelector("source[src]")?.src);
  }
  const urls = found.filter(Boolean).map((u) => new URL(u, document.baseURI).href);
  return [...new Set(urls)].filter((u) => /^https?:/i.test(u));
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
    const { urls, labels } = await runInPage(tabId, collectLinks, [onlySelection], frameId);
    const plainLabels = {};
    for (const [url, label] of Object.entries(labels)) {
      if (isWeb(url)) plainLabels[plainVideoLink(url)] ||= label;
    }
    return { urls: [...new Set(urls.map(plainVideoLink))], labels: plainLabels };
  } catch {
    return { urls: [], labels: {} }; // Pages of the browser itself cannot be read
  }
}

// Same rules as gallery_url() in crates/core/src/gallery.rs
const GALLERY_HOSTS = [
  "deviantart.com", "artstation.com", "flickr.com", "pixiv.net", "imgur.com",
  "danbooru.donmai.us", "furaffinity.net", "newgrounds.com", "behance.net"
];
const GALLERY_PATTERNS = ["tumblr.com", ...GALLERY_HOSTS].map((h) => `*://*.${h}/*`);
const TUMBLR_PAGES = new Set([
  "dashboard", "explore", "login", "logout", "register", "settings", "likes", "following",
  "followers", "tagged", "search", "inbox", "messages", "new", "activity", "communities",
  "domains", "help", "about", "policy", "privacy", "apps", "download", "live", "tips", "docs",
  "oauth"
]);

/** Address of the whole blog or gallery a page belongs to, or null. */
function galleryUrl(address) {
  if (!isWeb(address)) return null;
  const u = new URL(address);
  const parts = u.pathname.split("/").filter(Boolean);
  if (/(^|\.)tumblr\.com$/.test(u.hostname)) {
    const sub = u.hostname.slice(0, -"tumblr.com".length).replace(/\.$/, "");
    if (sub.includes(".") || ["assets", "static", "api"].includes(sub)) return null;
    let blog = sub;
    if (!sub || sub === "www") {
      blog = parts[0] === "blog" ? parts.slice(1).find((p) => p !== "view") : parts[0];
      blog = (blog || "").replace(/^@/, "");
    }
    return /^[a-z0-9-]+$/i.test(blog) && !TUMBLR_PAGES.has(blog)
      ? `https://${blog}.tumblr.com/`
      : null;
  }
  const known = GALLERY_HOSTS.some((h) => u.hostname === h || u.hostname.endsWith(`.${h}`));
  // A single image is better downloaded as it is
  const isFile = /\.(jpe?g|png|gif|webp|mp4|webm)$/i.test(u.pathname);
  return known && !isFile && parts.length > 0 ? address : null;
}

async function downloadGallery(address) {
  const url = galleryUrl(address);
  if (!url) throw new Error(t("noGallery"));
  return callHost({ action: "gallery", url });
}

/** What to follow from a page: from a YouTube video, its channel. */
async function followTarget(tab) {
  const gallery = galleryUrl(tab.url);
  if (gallery) return gallery;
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

/**
 * `signedIn`: also send the cookies of the sites, as the browser would. Only for files and media:
 * opening any link of a page that way could sign out or delete something.
 * `titled`: videos take the title of the page as their name.
 */
async function grab(urls, tab, { signedIn = false, titled = false, labels = {} } = {}) {
  if (urls.length === 0) throw new Error(t("noLinks"));
  const sent = urls.slice(0, MAX_GRABBED_LINKS);
  const cookies = {};
  if (signedIn) {
    for (const origin of new Set(sent.map((u) => new URL(u).origin))) {
      const cookie = await getCookieHeader(`${origin}/`, tab);
      if (cookie) cookies[origin] = cookie;
    }
  }
  await callHost({
    action: "grab",
    urls: sent,
    referer: tab?.url || null,
    user_agent: navigator.userAgent || null,
    cookies,
    page_title: tab ? await pageTitle(tab) : null,
    titled,
    labels: Object.fromEntries(sent.filter((u) => labels[u]).map((u) => [u, labels[u]]))
  });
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

// Set by each request on its own, or useless outside the browser. Same rules in models.rs
const OWN_HEADERS =
  /^(accept-encoding|connection|expect|host|keep-alive|priority|range|te|trailer|transfer-encoding|upgrade.*|x-client-data|content-.*|if-.*|proxy-.*)$/;
const MAX_PENDING_REQUESTS = 300;

/** Headers of the requests waiting for an answer, by id. */
const requestHeaders = new Map();

function describeRequest(headers) {
  const request = { referer: null, headers: {} };
  for (const { name, value } of headers || []) {
    const key = name.toLowerCase();
    if (key === "referer") request.referer = value;
    else if (key === "cookie") request.cookie = value;
    else if (key === "user-agent") request.user_agent = value;
    else if (value && !OWN_HEADERS.test(key)) request.headers[key] = value;
  }
  return request;
}

chrome.webRequest.onBeforeSendHeaders.addListener(
  (details) => {
    if (details.tabId < 0) return;
    requestHeaders.delete(details.requestId);
    requestHeaders.set(details.requestId, details.requestHeaders);
    if (requestHeaders.size > MAX_PENDING_REQUESTS) {
      requestHeaders.delete(requestHeaders.keys().next().value);
    }
  },
  { urls: ["http://*/*", "https://*/*"], types: ["xmlhttprequest", "media", "object", "other"] },
  // Chromium shows Referer, Origin and Cookie only if asked; Firefox always
  ["requestHeaders", chrome.webRequest.OnBeforeSendHeadersOptions?.EXTRA_HEADERS].filter(Boolean)
);

chrome.webRequest.onHeadersReceived.addListener(
  (details) => {
    const sentHeaders = requestHeaders.get(details.requestId);
    requestHeaders.delete(details.requestId);
    if (details.method !== "GET" && /_frame$/.test(details.type)) noteAnswer(details.url);
    if (details.tabId < 0 || !details.url) return;
    // Before a request to another site the browser may ask for permission (OPTIONS)
    if (details.method !== "GET") return;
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
        request: sentHeaders && describeRequest(sentHeaders),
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

/** Pages reached by sending a form: asking for them again would not give the same answer. */
const formAnswers = new Map();
function noteAnswer(url) {
  const now = Date.now();
  for (const [old, time] of formAnswers) {
    if (now - time > RECENT_WINDOW_MS) formAnswers.delete(old);
  }
  formAnswers.set(url, now);
}

/** What sites send to their own pages, sign-in included: never something to fetch twice. */
const PAGE_DATA = /^(text\/(html|javascript|event-stream)|application\/(xhtml\+xml|javascript|([\w.-]+\+)?json))\b/i;
const SIGN_IN = /\/(log-?in|sign-?in|sign-?up|log-?out|sign-?out|register|oauth2?|sso|saml2?|auth|authorize|callback)(\/|$)/i;

function belongsToBrowser(item, url) {
  if (formAnswers.has(url) || PAGE_DATA.test(item.mime || "")) return true;
  const { pathname } = new URL(url);
  const isFile = /\.(?!html?$|php$|aspx?$|jsp$)[a-z0-9]{2,8}$/i.test(pathname);
  return !isFile && SIGN_IN.test(pathname);
}


/** Hands a browser download over to CatchyAll. False if the browser has to keep it. */
async function handOver(item) {
  const url = item.finalUrl || item.url || "";
  if (!isWeb(url) || belongsToBrowser(item, url)) return false;
  const cfg = await getConfig();
  if (!cfg.enabled || isDomainExcluded(url, cfg.excludedDomains)) return false;
  // The file may be hosted elsewhere: what counts is also the site it was asked from
  if (item.referrer && isDomainExcluded(item.referrer, cfg.excludedDomains)) return false;
  if (isLeftToBrowser(item, url, cfg)) return false;
  try {
    // The browser does not say which tab it comes from: most likely the one in front
    const [tab] = isStream(url)
      ? await chrome.tabs.query({ active: true, lastFocusedWindow: true })
      : [];
    await sendDownload(url, item, {
      ...(tab && { is_media: true, page_title: await pageTitle(tab) }),
      original_url: item.url || null,
      filename: item.filename ? item.filename.split(/[\\/]/).pop() : null,
      total_bytes: item.totalBytes > 0 ? item.totalBytes : null,
      referer: item.referrer || null
    });
    return true;
  } catch (err) {
    console.warn("CatchyAll did not take the download, the browser keeps it:", err);
    return false;
  }
}

/** Removes the browser's own copy, only after CatchyAll has accepted the download. */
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
  // Firefox: the download starts at once, so it is held while CatchyAll replies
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
  { id: "gallery-link", title: "menuGallery", contexts: ["link"], links: GALLERY_PATTERNS },
  { id: "gallery-page", title: "menuGallery", contexts: ["page"], pages: GALLERY_PATTERNS },
  { id: "follow-page", title: "menuFollowPage", contexts: ["page"] }
];

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.removeAll(() => {
    for (const { id, title, contexts, pages, links } of MENUS) {
      chrome.contextMenus.create({
        id,
        title: t(title),
        contexts,
        documentUrlPatterns: pages || ["http://*/*", "https://*/*"],
        ...(links && { targetUrlPatterns: links })
      });
    }
  });
});

/** The title of a video, if its site does not tell it otherwise. */
async function linkText(tab, { linkUrl, frameId }) {
  const { labels } = await pageLinks(tab.id, false, frameId || 0);
  return labels[plainVideoLink(linkUrl.split("#")[0])] || null;
}

async function onMenu(info, tab) {
  const referer = info.frameUrl || info.pageUrl || null;
  switch (info.menuItemId) {
    case "link":
      if (!isWeb(info.linkUrl)) return;
      if (isStream(info.linkUrl)) return sendMedia(tab, info.linkUrl);
      return sendDownload(info.linkUrl, tab, {
        referer,
        page_title: await linkText(tab, info).catch(() => null)
      });
    case "follow-link":
      return isWeb(info.linkUrl) && follow(galleryUrl(info.linkUrl) || info.linkUrl);
    case "media":
      // Players often use addresses that only exist inside the page: use the page itself
      if (!isWeb(info.srcUrl)) return sendMedia(tab);
      if (info.mediaType === "image") return sendDownload(info.srcUrl, tab, { referer });
      return sendMedia(tab, info.srcUrl, null, referer);
    case "grab-selection": {
      const { urls, labels } = await pageLinks(tab.id, true, info.frameId || 0);
      return grab(urls, tab, { labels });
    }
    case "page-video":
      return sendMedia(tab);
    case "gallery-link":
      return downloadGallery(info.linkUrl);
    case "gallery-page":
      return downloadGallery(tab.url);
    case "follow-page":
      return follow(await followTarget(tab));
  }
}

/** Failures without a panel to show them in: they stay on the icon. */
function showFailure(err) {
  console.warn("CatchyAll:", err);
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
    const media = await detectedMedia(tab.id);
    const pictures = await runInPage(tab.id, collectMedia).catch(() => []);
    const { urls, labels } = await pageLinks(tab.id);
    return {
      title: await pageTitle(tab),
      media,
      links: urls,
      labels,
      pictures: pictures || [],
      gallery: galleryUrl(tab.url)
    };
  },
  async media({ tab, url, size }) {
    await sendMedia(tab, url, size || null);
    return t("sentMedia");
  },
  async gallery({ tab }) {
    await downloadGallery(tab.url);
    return t("sentGallery");
  },
  async follow({ tab }) {
    await follow(await followTarget(tab));
    return t("sentFollow");
  },
  grab: ({ tab, urls, ...options }) => grab(urls, tab, options)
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
