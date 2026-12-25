#!/usr/bin/env bash
# Publish one crate, or skip it if crates.io already has this version, so a
# release can bump only the crates that changed.
#   scripts/publish-crate.sh <crate> [--dry-run]
# Fails if the code changed since the last release but the version didn't:
# skipping would leave the change unpublished.
set -euo pipefail
cd "$(dirname "$0")/.."
crate=$1

version_in() { sed -n 's/^version = "\(.*\)"/\1/p' | head -1; }
version=$(version_in < "$crate/Cargo.toml")
last_tag=$(git describe --tags --abbrev=0 --match 'v*' HEAD^)

if [ "$(git show "$last_tag:$crate/Cargo.toml" | version_in)" = "$version" ] &&
  ! git diff --quiet "$last_tag" HEAD -- "$crate/src" "$crate/Cargo.toml"; then
  echo "$crate changed since $last_tag but is still $version: bump its version" >&2
  exit 1
fi

status=$(curl -sS -o /dev/null -w '%{http_code}' -A fieldworks-adapters-ci \
  "https://crates.io/api/v1/crates/$crate/$version")
if [ "$status" = 200 ]; then
  echo "$crate $version is already published, skipping"
else
  cargo publish -p "$crate" "${@:2}"
fi
