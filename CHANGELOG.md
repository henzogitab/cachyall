# Changelog

## Unreleased

### New
- **English interface**, with Italian available in Settings → Appearance. Messages, notifications and terminal commands follow the choice.
- **Total Privacy Vault**: hidden or encrypted downloads (AES-256-GCM) with a Master Passphrase or a password for a single file, and an optional automatic lock.
- **Encrypted folders**: downloads into Cryptomator, gocryptfs, Plasma Vault, VeraCrypt and LUKS volumes. Unfinished files stay inside them; if the folder is closed the download waits, and resumes when it is opened again.
- **Follow a link**: periodic checks of a channel, playlist, blog or file, even with the app closed.
- **Whole blogs and galleries** through the optional `gallery-dl`.
- **Several servers at once** with Metalink, always verified with the declared checksum.
- **Watch while downloading** in mpv, Haruna, VLC and other players.
- **Automatic checksums**: files are verified when the site publishes a checksum next to them.
- **Network rules**: download only with the VPN active, and wait on metered connections.
- **Browser extension 1.3.4**: new popup, stable ID, Firefox support, readable video names, and all the links or media of a page at once.

### Improved
- All the downloads waiting for a confirmation are shown together, and can be started or cancelled in one go.
- Destination folders are checked before downloading: the app says if a folder will be created, cannot be written, or is on a disk or network folder that is not connected.
- `yt-dlp`, `ffmpeg` and `gallery-dl` run in a sandbox, without access to your files.
- Each menu button shows only its own content; LinkGrabber analyses links in parallel.
- Smaller binaries, and a working progress bar on the Plasma task manager.

### Fixed
- Several cases in which Vault files could be lost while changing the Master Passphrase.
- A download refused by the app was lost by the browser too.
- Downloads to Btrfs disks failed with "the destination disk is not connected".
- Changing the number of connections during a download could damage the file.
- The browser extension could interfere with the login on some sites.
- Quitting could leave the background service running.

## 1.1.0 — 2026-12-21

- Debrid support: 10 services and a custom API editor, with their own settings tab.

## 1.0.0 — 2026-12-21

- First release.
