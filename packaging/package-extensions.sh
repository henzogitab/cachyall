#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXT_DIR="${ROOT_DIR}/browser-ext"
DIST_DIR="${ROOT_DIR}/dist"

mkdir -p "${DIST_DIR}"

# 1. Chromium / Brave / Vivaldi package
TMP_CR="$(mktemp -d)"
cp "${EXT_DIR}/manifest.json" "${EXT_DIR}/service-worker.js" "${EXT_DIR}/popup.html" "${EXT_DIR}/popup.js" "${TMP_CR}/"
cp -r "${EXT_DIR}/icons" "${TMP_CR}/"
(cd "${TMP_CR}" && zip -q -r "${DIST_DIR}/cachyall-ext-chromium.zip" .)
rm -rf "${TMP_CR}"

# 2. Firefox / Zen package
TMP_FF="$(mktemp -d)"
cp "${EXT_DIR}/manifest.firefox.json" "${TMP_FF}/manifest.json"
cp "${EXT_DIR}/service-worker.js" "${EXT_DIR}/popup.html" "${EXT_DIR}/popup.js" "${TMP_FF}/"
cp -r "${EXT_DIR}/icons" "${TMP_FF}/"
(cd "${TMP_FF}" && zip -q -r "${DIST_DIR}/cachyall-ext-firefox.zip" .)
rm -rf "${TMP_FF}"

echo "Packaged extensions in ${DIST_DIR}:"
ls -lh "${DIST_DIR}/cachyall-ext-chromium.zip" "${DIST_DIR}/cachyall-ext-firefox.zip"
