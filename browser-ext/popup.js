const $ = (id) => document.getElementById(id);
const t = (key, ...args) => chrome.i18n.getMessage(key, args.map(String)) || key;

const PAUSE_MS = 5 * 60 * 1000;
const VIDEO_HOSTS = [
  "youtube.com", "youtu.be", "twitch.tv", "vimeo.com", "dailymotion.com", "soundcloud.com",
  "bandcamp.com", "tiktok.com", "instagram.com", "x.com", "twitter.com", "reddit.com",
  "rumble.com", "odysee.com"
];
const FILE_LINK =
  /\.(zip|7z|rar|tar|t?gz|t?bz2|t?xz|zst|iso|img|deb|rpm|appimage|flatpak|exe|msi|dmg|apk|pdf|epub|docx?|xlsx?|pptx?|od[tsp]|mp3|flac|m4a|ogg|opus|wav|mp4|mkv|webm|avi|mov|torrent|metalink|meta4)$/i;

let tab = null;
let host = null;
let config = null;

function hostMatches(name, domain) {
  return name === domain || name.endsWith(`.${domain}`);
}

/** What can be done with a page: { video, follow } hold the label of each button. */
function pageActions(url) {
  if (!VIDEO_HOSTS.some((d) => hostMatches(host, d))) return {};
  if (!hostMatches(host, "youtube.com")) {
    return { video: "downloadPage", follow: "followPage" };
  }
  const path = url.pathname;
  if (/^\/(watch$|shorts\/|live\/)/.test(path)) {
    return { video: "downloadVideo", follow: "followChannel" };
  }
  if (path === "/playlist") return { video: "downloadPage", follow: "followPlaylist" };
  if (/^\/(@|channel\/|c\/|user\/)/.test(path)) return { follow: "followChannel" };
  return {}; // Home page, search results...
}

function showMessage(text, bad = false) {
  const el = $("message");
  el.textContent = text;
  el.classList.toggle("bad", bad);
  el.hidden = !text;
}

async function ask(type, extra = {}) {
  const resp = await chrome.runtime.sendMessage({ type, tab, ...extra });
  if (!resp?.ok) throw new Error(resp?.message || t("unknownError"));
  return resp.value;
}

/** Runs the action of a button and shows how it went. */
function onPress(button, type, extra) {
  button.addEventListener("click", async () => {
    button.disabled = true;
    showMessage(t("sending"));
    try {
      showMessage(await ask(type, extra));
    } catch (err) {
      showMessage(err.message, true);
    }
    button.disabled = false;
  });
}

function showButton(id, label, type, extra) {
  const button = $(id);
  button.textContent = label;
  button.hidden = false;
  onPress(button, type, extra);
}

function renderConfig() {
  const left = Math.ceil((config.pausedUntil - Date.now()) / 60000);
  const paused = left > 0;
  const siteOff = host && config.excludedDomains.some((d) => hostMatches(host, d));
  $("enabled").checked = config.enabled;
  $("interceptState").textContent = !config.enabled
    ? t("interceptOff")
    : paused
      ? t("interceptPaused", left)
      : siteOff
        ? t("interceptSiteOff")
        : t("interceptOn");
  $("pause").textContent = paused ? t("resume") : t("pause");
  $("site").hidden = !host;
  if (host) $("site").textContent = siteOff ? t("includeSite", host) : t("excludeSite", host);
}

async function save(changes) {
  Object.assign(config, changes);
  await chrome.storage.local.set(changes);
  renderConfig();
}

function formatSize(bytes) {
  if (!bytes) return "";
  return bytes >= 1024 * 1024
    ? ` · ${(bytes / (1024 * 1024)).toFixed(1)} MB`
    : ` · ${Math.round(bytes / 1024)} KB`;
}

function renderMedia(items, title) {
  $("media").hidden = items.length === 0;
  for (const item of items) {
    const row = document.createElement("li");
    const info = document.createElement("div");
    const name = document.createElement("span");
    // The address of a video is rarely readable: it stays in the tooltip
    name.textContent = title || item.label;
    name.title = `${name.textContent}\n${item.url}`;
    // The size of a stream is only the one of its index
    const isStream = /^(HLS|DASH)/.test(item.kind);
    const detail = document.createElement("span");
    detail.className = "detail";
    detail.textContent = item.kind + (isStream ? "" : formatSize(item.size));
    info.append(name, detail);
    const button = document.createElement("button");
    button.textContent = t("download");
    onPress(button, "media", { url: item.url, size: item.size });
    row.append(info, button);
    $("mediaList").append(row);
  }
}

function browserName() {
  if (/Firefox/.test(navigator.userAgent)) return "firefox";
  if (navigator.brave) return "brave";
  if (/Vivaldi/.test(navigator.userAgent)) return "vivaldi";
  const brands = navigator.userAgentData?.brands || [];
  return brands.some((b) => b.brand === "Google Chrome") ? "chrome" : "chromium";
}

async function checkConnection() {
  const { version } = chrome.runtime.getManifest();
  $("connection").textContent = t("checking");
  try {
    await ask("ping");
    $("connection").textContent = `${t("connected")} · ${version} · ${chrome.runtime.id}`;
  } catch (err) {
    $("connection").textContent = `${t("notConnected")} · ${version} · ${chrome.runtime.id}`;
    $("setupCommand").textContent = `catchyall setup-${browserName()}`;
    $("setupError").textContent = err.message;
    $("setup").hidden = false;
    showMessage("");
  }
}

async function renderPage() {
  if (!host) return;
  const { video, follow } = pageActions(new URL(tab.url));
  if (video) showButton("downloadPage", t(video), "media", { url: tab.url });
  if (follow) showButton("followPage", t(follow), "follow");
  $("page").hidden = !(video || follow);

  const { title, media, links, labels, pictures, gallery } = await ask("tab_info");
  if (title === undefined) {
    // This panel is read from the disk each time, the rest only when the extension is reloaded
    showMessage(t("reloadExtension"), true);
  }
  if (gallery) {
    showButton("grabGallery", t("grabGallery"), "gallery");
    if (!follow) showButton("followPage", t("followGallery"), "follow");
    $("page").hidden = false;
  }
  renderMedia(media, title);
  if (hostMatches(host, "youtube.com")) {
    // The other links are menus and channels, each with thousands of videos
    const here = new URL(tab.url).searchParams.get("v");
    const videos = links.filter((link) => {
      const u = new URL(link);
      if (!hostMatches(u.hostname, "youtube.com")) return false;
      const id = u.pathname === "/watch" && u.searchParams.get("v");
      return id ? id !== here : /^\/shorts\/./.test(u.pathname);
    });
    if (videos.length > 0) {
      showButton("grabAll", t("grabVideos", videos.length), "grab", { urls: videos, labels });
      $("page").hidden = false;
    }
    return;
  }
  const files = links.filter((u) => FILE_LINK.test(new URL(u).pathname));
  if (files.length > 0) {
    showButton("grabFiles", t("grabFiles", files.length), "grab", {
      urls: files,
      labels,
      signedIn: true
    });
  }
  if (pictures.length > 0) {
    showButton("grabMedia", t("grabMedia", pictures.length), "grab", {
      urls: pictures,
      signedIn: true,
      titled: true
    });
  }
  if (links.length > files.length) {
    showButton("grabAll", t("grabAll", links.length), "grab", { urls: links, labels });
  }
  if (links.length > 0 || pictures.length > 0) $("page").hidden = false;
}

$("enabled").addEventListener("change", () => save({ enabled: $("enabled").checked }));
$("minSizeMb").addEventListener("change", () =>
  save({ minSizeMb: Math.max(0, Number($("minSizeMb").value) || 0) })
);
const typeBoxes = [...document.querySelectorAll("[name=browserType]")];
for (const box of typeBoxes) {
  box.addEventListener("change", () =>
    save({ browserTypes: typeBoxes.filter((b) => b.checked).map((b) => b.value) })
  );
}
$("browserExtensions").addEventListener("change", () => {
  const found = $("browserExtensions").value.toLowerCase().match(/[a-z0-9]+/g) || [];
  save({ browserExtensions: [...new Set(found)] });
  $("browserExtensions").value = config.browserExtensions.join(" ");
});
$("pause").addEventListener("click", () =>
  save({ pausedUntil: config.pausedUntil > Date.now() ? 0 : Date.now() + PAUSE_MS })
);
$("site").addEventListener("click", () => {
  const without = config.excludedDomains.filter((d) => !hostMatches(host, d));
  const isOff = without.length < config.excludedDomains.length;
  save({ excludedDomains: isOff ? without : [...config.excludedDomains, host] });
});

async function init() {
  document.documentElement.lang = chrome.i18n.getUILanguage();
  for (const el of document.querySelectorAll("[data-i18n]")) {
    el.textContent = t(el.dataset.i18n);
  }
  config = await chrome.storage.local.get({
    enabled: true,
    pausedUntil: 0,
    minSizeMb: 0,
    browserTypes: [],
    browserExtensions: [],
    excludedDomains: [],
    lastError: ""
  });
  $("minSizeMb").value = config.minSizeMb;
  $("browserExtensions").value = config.browserExtensions.join(" ");
  for (const box of typeBoxes) box.checked = config.browserTypes.includes(box.value);
  const [active] = await chrome.tabs.query({ active: true, currentWindow: true });
  if (active && /^https?:/.test(active.url || "")) {
    const { id, url, title, incognito, cookieStoreId } = active;
    tab = { id, url, title, incognito, cookieStoreId };
    host = new URL(url).hostname.toLowerCase();
  }
  renderConfig();
  if (config.lastError) {
    showMessage(t("lastError", config.lastError), true);
    // Seen: it does not have to stay on the icon
    chrome.storage.local.remove("lastError");
    chrome.action.setBadgeText({ text: "" });
  }
  await Promise.all([checkConnection(), renderPage()]);
}

init();
