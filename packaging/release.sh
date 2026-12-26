#!/usr/bin/env bash
# Publishes the version written in Cargo.toml. It can be run again if it stops halfway.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

fail() { echo "✗ $*" >&2; exit 1; }
step() { echo; echo "==> $*"; }

repo="https://github.com/henzogitab/catchyall"
version="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
tag="v${version}"
notes="dist/RELEASE_NOTES.md"

[[ -n "$version" ]] || fail "No version in Cargo.toml"
[[ "$(git branch --show-current)" == main ]] || fail "Not on the main branch"
[[ -z "$(git status --porcelain)" ]] || fail "There are changes not committed yet"

command -v zip > /dev/null || fail "zip is missing: sudo pacman -S zip"

mkdir -p dist
# The section of this version, without its title
awk -v v="## ${version} " 'index($0, "## ") == 1 { on = index($0, v) == 1; next } on' \
  CHANGELOG.md | sed '/./,$!d' > "$notes"
[[ -s "$notes" ]] || fail "No notes for ${version} in CHANGELOG.md"

step "Packaging the browser extensions"
bash packaging/package-extensions.sh

step "Publishing the tag ${tag}"
if ! git rev-parse -q --verify "refs/tags/${tag}" > /dev/null; then
  git tag -a "$tag" -m "CatchyAll ${tag}"
fi
git push origin main "$tag"

step "Updating the Arch package"
archive="$(mktemp)"
trap 'rm -f "$archive"' EXIT
curl -fsSL --retry 5 --retry-all-errors --retry-delay 3 \
  -o "$archive" "${repo}/archive/refs/tags/${tag}.tar.gz"
tar -tzf "$archive" > /dev/null || fail "The archive of GitHub is damaged"
sum="$(sha256sum "$archive" | cut -d' ' -f1)"
old="$(sed -n 's/^pkgver=//p' packaging/PKGBUILD)"
sed -i -e "s/^pkgver=.*/pkgver=${version}/" -e "s/^sha256sums=.*/sha256sums=('${sum}')/" \
  packaging/PKGBUILD
sed -i -e "s/${old//./\\.}/${version}/g" -e "s/sha256sums = .*/sha256sums = ${sum}/" \
  packaging/.SRCINFO
if [[ -n "$(git status --porcelain packaging)" ]]; then
  git commit -q -m "packaging: Arch package ${version}" packaging/PKGBUILD packaging/.SRCINFO
  git push origin main
fi

step "Creating the release"
files=(dist/catchyall-ext-chromium.zip dist/catchyall-ext-firefox.zip)
if command -v gh > /dev/null && gh auth status > /dev/null 2>&1; then
  if gh release view "$tag" > /dev/null 2>&1; then
    gh release upload "$tag" "${files[@]}" --clobber
  else
    gh release create "$tag" "${files[@]}" --title "CatchyAll ${tag}" --notes-file "$notes" --latest
  fi
  echo "✓ ${repo}/releases/tag/${tag}"
else
  echo "Tag and package are published. To finish by hand, open:"
  echo "  ${repo}/releases/new?tag=${tag}&title=CatchyAll%20${tag}"
  echo "paste the text of ${notes}, attach the two .zip files of dist/ and press Publish."
fi
