# CatchyAll

A fast, lightweight, native Wayland download & media manager written in **Rust** for **CachyOS / Arch Linux (KDE Plasma)** — built as a modern, zero-JVM alternative to JDownloader 2 + Video DownloadHelper.

> CatchyAll is an independent project, not affiliated with or endorsed by CachyOS.

## Key Features

### Download Engine & Queue
- **Multi-connection HTTP/HTTPS** with dynamic **work-stealing** across chunks and crash-safe **resume** (`Accept-Ranges`, `ETag`/`If-Range`, SQLite WAL).
- **Auto-retry with exponential backoff** (`1s → 3s → 6s`) on transient network/5xx errors, plus expired-link URL refresh without losing downloaded bytes.
- **Separate partials directory**: `.part` files live in `~/.local/share/catchyall/partials/` and are moved atomically (or copied cross-device) to your destination folder only at 100% completion.
- **Lex specialis folder routing**: set a generic **Catch-All** folder (`~/Downloads`) plus optional per-type overrides (**Video**, **Audio**, **ISO**, **Archives**, **Documents**) — leave any category empty to use Catch-All.
- **Zero history on disk**: completed and cancelled downloads are immediately deleted from SQLite; only partial and queued downloads persist across reboots.
- **Checksum verification (SHA256 / MD5)**: optional hash check before finalizing downloads.
- **Queue priority (`↑` / `↓`)**, **dynamic speed limiter**, **HTTP Proxy**, **hourly scheduler**, and **post-queue system actions** (*Suspend* / *Shutdown* via `systemd`) with automatic **sleep inhibition** while downloading.
- **Debrid support (10 presets + Custom API editor)**: automatic filehoster unlocking for **Real-Debrid**, **AllDebrid**, **Premiumize.me**, **Debrid-Link**, **TorBox**, **Offcloud**, **World-Debrid**, **LinkSnappy**, **Mega-Debrid**, **Deepbrid**, plus a **Custom** API editor for any other Debrid service.

### Video, Audio & Subtitles (`yt-dlp` + `ffmpeg`)
- **Video + Audio** with dynamically probed resolutions (`4K`, `1440p`, `1080p`, `720p`, …) and container choice (`mp4`, `mkv`, `webm`).
- **Audio Only** extraction (`mp3`, `opus`, `m4a`, `flac`).
- **Subtitles**: download separate `.srt` files next to the video, **burn subtitles** into the video via `ffmpeg`, or download **subtitles only (`.srt`)**, with language selector (`IT + EN`, `Italian`, `English`, `All`).
- **Embedded metadata, cover art & chapters** (`--embed-metadata --embed-thumbnail --embed-chapters`), **SponsorBlock**, **Clip time range** (`01:30-03:45`), and **chronological `YYYY-MM-DD` / `001` filename prefixes** for playlists & channels.
- **Several servers at once (Metalink)**: a `.meta4` / `.metalink` link, or the list published next to a large file, spreads the connections over all the mirrors; the result is always verified with the declared checksum.
- **Watch while downloading**: opens an unfinished video or audio file in mpv, Haruna, VLC... downloading first what is being played.
- **Sandboxed `yt-dlp` and `ffmpeg`**: thanks to Landlock and seccomp they only reach the folder of the download, not your files.
- **Privacy by site**: in clear, hidden while downloading, or in the Vault (hidden name, or encrypted with AES-256-GCM). One choice for all the files, a different one for some sites or for a single download.
- **Encrypted storage**: Cryptomator, gocryptfs, Plasma Vaults, VeraCrypt volumes and external LUKS disks. Unfinished files stay inside them; if they are closed the download waits, and resumes when they are opened again.
- **Whole blogs and galleries**: Tumblr, DeviantArt, ArtStation, Flickr... through the optional `gallery-dl` (`sudo pacman -S gallery-dl`), resumable and sandboxed.
- **Follow a link**: periodic checks of a channel, playlist or file, downloading only what is new, even with the app closed (systemd user timer, nothing stays in memory). Only a hash of each item seen is stored.
- **One place for links**: paste one or many, load a `.txt` list or a whole playlist, or send them from the browser. They all wait in the same list, with a **search filter**, the same quality or folder for all, and an optional **Clipboard Watcher**.

### Browser Integration & Native Wayland Desktop
- **Manifest V3 extension** for **Brave, Chrome, Chromium, Vivaldi** and **Firefox / Zen**:
  - Intercepts downloads with cookies, referrer & User-Agent via Native Messaging (`catchyall-host`).
  - **Leave to the browser** what you want: by type (images, documents, media, archives), by extension, or files up to a given size.
  - **Per-site exclusion** (1-click bypass for panels with one-time download tokens).
  - **Video DownloadHelper-style media sniffer** (read-only `webRequest`): detects HLS (`.m3u8`, auto-inspecting `#EXT-X-STREAM-INF` masters, resolution & duration), DASH (`.mpd`), and direct `.mp4`/`.webm` streams.
- **Runs independently of the browser**: close Brave and CatchyAll keeps downloading in the **KDE Plasma system tray** (`iced::daemon` + `ksni`, true close-to-tray on Wayland).
- **On-demand lifecycle**: zero autostart at boot; launches manually or automatically when the browser sends a download.
- **English or Italian** interface, chosen in Settings → Appearance (English by default).
- **Dark / Light theme** selector and **full CLI** (`catchyall add`, `status`, `pause-all`, `resume-all`, `quit`).

## Install (CachyOS / Arch Linux)

Optional media dependencies:
```bash
sudo pacman -S yt-dlp ffmpeg
sudo pacman -S gallery-dl   # optional: whole blogs and galleries
sudo pacman -S python-curl_cffi   # optional: videos of sites that only accept real browsers
```

### Option A — Install as an Arch/CachyOS package (`makepkg -si`)
```bash
git clone https://github.com/henzogitab/catchyall.git
cd catchyall/packaging
makepkg -si
```

### Option B — Build & install locally to `~/.local/bin`
```bash
cargo build --release --workspace
./target/release/catchyall install-desktop
```

### Connect Browser Extension

**Brave / Chrome / Chromium / Vivaldi:**
1. Open `brave://extensions` (or `chrome://extensions`), enable **Developer mode**, click **Load unpacked**, and select `browser-ext/`. With the Arch package the folder is `/usr/share/catchyall/browser-ext`; it is also attached to each [release](https://github.com/henzogitab/catchyall/releases) as `catchyall-ext-chromium.zip`, to be extracted first.
2. Run:
   ```bash
   catchyall setup-brave
   # or: setup-chrome / setup-chromium / setup-vivaldi
   ```

**Firefox / Zen Browser:**
1. Run:
   ```bash
   catchyall setup-firefox
   ```
2. Download `catchyall-ext-firefox.zip` from the latest [release](https://github.com/henzogitab/catchyall/releases), or build it with `./packaging/package-extensions.sh`, and load it as a temporary add-on in `about:debugging`.

## CLI & Native MCP Server (AI Integration)

```bash
catchyall                                          # Launch Wayland GUI + KDE tray
catchyall add <URL> [--dir PATH] [--paused] [--checksum HASH]
catchyall status                                   # List active/partial downloads
catchyall pause-all
catchyall resume-all
catchyall quit                                     # Cleanly stop catchyalld daemon
catchyall mcp                                      # Run stdio MCP server (JSON-RPC 2.0)
```

Connect CatchyAll to any MCP-compatible AI client (Antigravity, Claude Desktop, Cursor, Gemini CLI, Claude Code) with zero background overhead:

```json
{
  "mcpServers": {
    "catchyall": {
      "command": "catchyall",
      "args": ["mcp"]
    }
  }
}
```

Exposed MCP tools: `list_downloads`, `add_download` (HTTP + video/audio/subtitles/clip/SponsorBlock), `grab_links`, `pause_download`, `resume_download`, `cancel_download`, `pause_all`, `resume_all`, `set_speed_limit`.

## Packaging (AUR & GitHub Releases)

- Arch/CachyOS AUR `PKGBUILD`: [`packaging/PKGBUILD`](packaging/PKGBUILD)
- What changed in each version: [`CHANGELOG.md`](CHANGELOG.md)
- Package browser extensions for GitHub Releases: `./packaging/package-extensions.sh`
- Publish the version written in `Cargo.toml` (tag, checksum of the Arch package, GitHub release): `bash packaging/release.sh`

## License

Licensed under the GNU General Public License v3.0 or later (`GPL-3.0-or-later`).
