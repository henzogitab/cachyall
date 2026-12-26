# Changelog

## 1.3.0 — 2026-12-26

- **CachyAll is now called CatchyAll**: it catches every kind of download, and has a name of its own. Settings, unfinished downloads, followed links and the Vault are moved to the new name by themselves at the first start, and Vault files made before keep opening.
- The command is now `catchyall`; `cachyall` still works.
- Browsers already connected are connected again by `catchyall install-desktop` or by opening the app. The extension, now 1.3.10, has to be updated together with it.
- Videos keep their real name also when `yt-dlp` cannot read the title from the site: the one of the page, or of the link, is used.
- Videos opened from the home page of YouTube, or of other sites that do not reload the page, were called like the site.

## 1.2.0 — 2026-12-26

### New
- **English interface**, with Italian available in Settings → Appearance. Messages, notifications and terminal commands follow the choice.
- **Total Privacy Vault**: hidden or encrypted downloads (AES-256-GCM) with a Master Passphrase or a password for a single file, and an optional automatic lock.
- **Privacy by site**: files of the sites you choose are hidden or go to the Vault, all the others stay in clear. It can also be changed for a single download.
- **Leave to the browser**: images, documents, media, archives, any extension, or files up to a given size are not taken over by CachyAll.
- **Encrypted folders**: downloads into Cryptomator, gocryptfs, Plasma Vault, VeraCrypt and LUKS volumes. Unfinished files stay inside them; if the folder is closed the download waits, and resumes when it is opened again.
- **Follow a link**: periodic checks of a channel, playlist, blog or file, even with the app closed.
- **Whole blogs and galleries** through the optional `gallery-dl`.
- **Several servers at once** with Metalink, always verified with the declared checksum.
- **Watch while downloading** in mpv, Haruna, VLC and other players.
- **Automatic checksums**: files are verified when the site publishes a checksum next to them.
- **Network rules**: download only with the VPN active, and wait on metered connections.
- **Browser extension 1.3.7**: new popup, stable ID, Firefox support, readable video names, and all the links or media of a page at once.

### Improved
- If the disk of a download is disconnected the app says it right away, and finishes by itself when the disk is connected again.
- The "Lock session" button is now "Close the Vault": it says what it does, and is shown only when there is something to protect. A file that ends while the Vault is closed is saved as soon as it is opened.
- A link to follow can be cancelled while it is being filled in or checked.
- Videos of players embedded from another site no longer fail with "403 Forbidden": the request of the browser is repeated as it was. If a site only accepts real browsers, the optional `python-curl_cffi` is used.
- Files of the Vault moved to another folder can be located again, all together.
- One screen for links: what you paste and what the browser sends, single downloads or all the links of a page, wait in the same list. It replaces LinkGrabber and "+ URL", and it can be filtered, started or cancelled in one go, with the same quality or folder for all.
- Destination folders are checked before downloading: the app says if a folder will be created, cannot be written, or is on a disk or network folder that is not connected.
- `yt-dlp`, `ffmpeg` and `gallery-dl` run in a sandbox, without access to your files.
- Each menu button shows only its own content; many links are analysed in parallel.
- Smaller binaries, and a working progress bar on the Plasma task manager.

### Fixed
- Videos that are plain files, sent from the browser popup, went through `yt-dlp`: now they use more connections and can be watched while downloading.
- Several cases in which Vault files could be lost while changing the Master Passphrase.
- A download refused by the app was lost by the browser too.
- Downloads to Btrfs disks failed with "the destination disk is not connected".
- Changing the number of connections during a download could damage the file.
- The browser extension could interfere with the login on some sites.
- Quitting could leave the background service running.
- `cachyall quit` showed an error when the app was already closed.
- The Arch package could fail to build with the default `makepkg` options.

## 1.1.0 — 2026-12-21

- Debrid support: 10 services and a custom API editor, with their own settings tab.

## 1.0.0 — 2026-12-21

- First release.
