const enabledEl = document.getElementById("enabled");
const minSizeEl = document.getElementById("minSizeMb");
const pause5Btn = document.getElementById("pause5Btn");
const toggleSiteBtn = document.getElementById("toggleSiteBtn");
const testBtn = document.getElementById("testBtn");
const statusEl = document.getElementById("status");
const extIdHint = document.getElementById("extIdHint");
const downloadPageMediaBtn = document.getElementById("downloadPageMediaBtn");
const mediaSection = document.getElementById("mediaSection");
const mediaListEl = document.getElementById("mediaList");

const KNOWN_VIDEO_HOSTS = [
  "youtube.com",
  "youtu.be",
  "music.youtube.com",
  "twitch.tv",
  "vimeo.com",
  "dailymotion.com",
  "soundcloud.com",
  "bandcamp.com",
  "tiktok.com",
  "instagram.com",
  "x.com",
  "twitter.com",
  "reddit.com",
  "rumble.com",
  "odysee.com"
];

let currentTab = null;
let currentHost = null;
let excludedDomains = [];
let pausedUntil = 0;

function renderPauseButton() {
  const remainingMs = pausedUntil - Date.now();
  if (remainingMs > 0) {
    const mins = Math.floor(remainingMs / 60000);
    const secs = Math.floor((remainingMs % 60000) / 1000);
    pause5Btn.textContent = `Riprendi ora (in pausa ${mins}m ${String(secs).padStart(2, "0")}s)`;
    pause5Btn.className = "excluded";
  } else {
    pause5Btn.textContent = "Pausa intercettazione 5 min";
    pause5Btn.className = "secondary";
  }
}

function isKnownVideoSite(host) {
  if (!host) return false;
  return KNOWN_VIDEO_HOSTS.some((h) => host === h || host.endsWith(`.${h}`));
}

function formatBytes(b) {
  if (!b || b <= 0) return "";
  if (b >= 1024 * 1024) return ` (${(b / (1024 * 1024)).toFixed(1)} MB)`;
  return ` (${(b / 1024).toFixed(0)} KB)`;
}

function renderSiteButton() {
  if (!currentHost) {
    toggleSiteBtn.style.display = "none";
    return;
  }
  toggleSiteBtn.style.display = "block";
  const isExcluded = excludedDomains.includes(currentHost);
  if (isExcluded) {
    toggleSiteBtn.textContent = `Riattiva su ${currentHost}`;
    toggleSiteBtn.className = "excluded";
  } else {
    toggleSiteBtn.textContent = `Escludi ${currentHost} (usa Brave)`;
    toggleSiteBtn.className = "secondary";
  }
}

async function sendMediaItem(url, size) {
  statusEl.textContent = "Invio a CachyAll in corso...";
  statusEl.className = "status";
  try {
    const resp = await chrome.runtime.sendMessage({
      type: "send_media",
      url,
      size: size || null,
      pageTitle: currentTab?.title || null,
      referer: currentTab?.url || null
    });
    if (resp?.ok) {
      statusEl.textContent = "Inviato a CachyAll! Scegli qualità o Solo Audio nella finestra.";
      statusEl.className = "status ok";
    } else {
      statusEl.textContent = `Errore: ${resp?.message || "host non raggiungibile"}`;
      statusEl.className = "status err";
    }
  } catch (err) {
    statusEl.textContent = `Errore: ${err?.message || String(err)}`;
    statusEl.className = "status err";
  }
}

function renderMediaList(items) {
  mediaListEl.textContent = "";
  if (!items || items.length === 0) {
    mediaSection.style.display = "none";
    return;
  }
  mediaSection.style.display = "block";

  for (const item of items) {
    const row = document.createElement("div");
    row.className = "media-item";

    const info = document.createElement("div");
    info.className = "media-info";

    const tag = document.createElement("span");
    tag.className = "media-tag";
    tag.textContent = item.kind;

    const label = document.createElement("div");
    label.className = "media-label";
    label.title = item.url;
    label.appendChild(tag);
    label.appendChild(document.createTextNode(`${item.label}${formatBytes(item.size)}`));

    info.appendChild(label);

    const btn = document.createElement("button");
    btn.className = "media-dl-btn";
    btn.textContent = "Scarica";
    btn.addEventListener("click", () => sendMediaItem(item.url, item.size));

    row.appendChild(info);
    row.appendChild(btn);
    mediaListEl.appendChild(row);
  }
}

async function init() {
  const data = await chrome.storage.local.get({
    enabled: true,
    pausedUntil: 0,
    minSizeMb: 0,
    excludedDomains: [],
    lastStatus: "",
    lastError: ""
  });

  enabledEl.checked = Boolean(data.enabled);
  pausedUntil = Number(data.pausedUntil) || 0;
  minSizeEl.value = String(data.minSizeMb ?? 0);
  excludedDomains = Array.isArray(data.excludedDomains) ? data.excludedDomains : [];
  renderPauseButton();

  try {
    const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
    currentTab = tab || null;
    if (tab?.url && (tab.url.startsWith("http://") || tab.url.startsWith("https://"))) {
      currentHost = new URL(tab.url).hostname.toLowerCase();
    }
  } catch {
    currentTab = null;
    currentHost = null;
  }

  renderSiteButton();

  if (currentTab?.url && isKnownVideoSite(currentHost)) {
    downloadPageMediaBtn.style.display = "block";
  }

  if (currentTab?.id != null) {
    try {
      const resp = await chrome.runtime.sendMessage({
        type: "get_tab_media",
        tabId: currentTab.id
      });
      renderMediaList(resp?.items || []);
    } catch {}
  }

  if (data.lastStatus === "error" && data.lastError) {
    statusEl.textContent = `Ultimo errore: ${data.lastError}`;
    statusEl.className = "status err";
  } else if (data.lastStatus === "ok") {
    statusEl.textContent = "Ultimo invio a CachyAll riuscito.";
    statusEl.className = "status ok";
  }

  extIdHint.textContent = `Extension ID: ${chrome.runtime.id}`;
}

downloadPageMediaBtn.addEventListener("click", () => {
  if (currentTab?.url) {
    sendMediaItem(currentTab.url, null);
  }
});

enabledEl.addEventListener("change", async () => {
  await chrome.storage.local.set({ enabled: enabledEl.checked });
});

minSizeEl.addEventListener("change", async () => {
  const val = Math.max(0, Number(minSizeEl.value) || 0);
  await chrome.storage.local.set({ minSizeMb: val });
});

pause5Btn.addEventListener("click", async () => {
  if (pausedUntil > Date.now()) {
    pausedUntil = 0;
  } else {
    pausedUntil = Date.now() + 5 * 60 * 1000;
  }
  await chrome.storage.local.set({ pausedUntil });
  renderPauseButton();
});

toggleSiteBtn.addEventListener("click", async () => {
  if (!currentHost) return;
  if (excludedDomains.includes(currentHost)) {
    excludedDomains = excludedDomains.filter((d) => d !== currentHost);
  } else {
    excludedDomains.push(currentHost);
  }
  await chrome.storage.local.set({ excludedDomains });
  renderSiteButton();
});

testBtn.addEventListener("click", async () => {
  statusEl.textContent = "Connessione a cachyall-host...";
  statusEl.className = "status";
  try {
    const resp = await chrome.runtime.sendMessage({ type: "ping_host" });
    if (resp?.ok) {
      statusEl.textContent = `Host OK: ${resp.message}`;
      statusEl.className = "status ok";
    } else {
      statusEl.textContent = `Host non raggiungibile: ${resp?.message || "esegui cachyall setup-brave"}`;
      statusEl.className = "status err";
    }
  } catch (err) {
    statusEl.textContent = `Errore: ${err?.message || String(err)}`;
    statusEl.className = "status err";
  }
});

init();
