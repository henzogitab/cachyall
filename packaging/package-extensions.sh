#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXT_DIR="${ROOT_DIR}/browser-ext"
DIST_DIR="${ROOT_DIR}/dist"

mkdir -p "${DIST_DIR}"

# package <manifest> <output>: everything in browser-ext, with only that manifest
package() {
  local tmp
  tmp="$(mktemp -d)"
  cp -r "${EXT_DIR}"/{icons,_locales,service-worker.js,popup.html,popup.css,popup.js} "${tmp}/"
  cp "${EXT_DIR}/$1" "${tmp}/manifest.json"
  # -FS also drops files that are no longer there from an older package
  (cd "${tmp}" && zip -q -r -FS "${DIST_DIR}/$2" .)
}

package manifest.json catchyall-ext-chromium.zip         # Chromium / Brave / Vivaldi
package manifest.firefox.json catchyall-ext-firefox.zip  # Firefox / Zen

echo "Packaged extensions in ${DIST_DIR}:"
ls -lh "${DIST_DIR}/catchyall-ext-chromium.zip" "${DIST_DIR}/catchyall-ext-firefox.zip"
