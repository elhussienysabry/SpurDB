#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Downloads DuckDB's prebuilt static libraries for a target, verifies them, and prints
# the variables that make `--features duckdb-engine` link them instead of compiling
# DuckDB (see build.rs). CI appends the output to $GITHUB_ENV.
#
#   bash scripts/duckdb-prebuilt.sh <dir> [target-triple]   # default: the host
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

dir=${1:?usage: $0 <dir> [target-triple]}
target=${2:-$(rustc -vV | sed -n 's/^host: //p')}

# Must match the DuckDB that libduckdb-sys pins; checked below.
version=v2.0.1
case "$target" in
  x86_64-unknown-linux-gnu) asset=linux-amd64 sha=2d5655fd5948dfb0cd16df5fc8f7cdf0b37948374cf0629af995cf4a5e3a4c82 ;;
  aarch64-unknown-linux-gnu) asset=linux-arm64 sha=3d581ff935f1836363cc459e640737cdc1892ab3ed69e74853e93f01d9d071f0 ;;
  aarch64-apple-darwin) asset=osx-arm64 sha=adaada35202db67d010b06277320aa700f1313d9997b549a948349c9fd749a41 ;;
  x86_64-apple-darwin) asset=osx-amd64 sha=c4458122a44182f8e790d2b1e731139d7f8437ce0b14fe5a0e461612979db76b ;;
  *) echo "duckdb-prebuilt: no prebuilt DuckDB for $target" >&2; exit 1 ;;
esac

sys=$(cargo metadata --locked --format-version 1 --features duckdb-engine \
  | jq -r '.packages[] | select(.name == "libduckdb-sys") | .manifest_path' | xargs dirname)
pinned=$(sed -n 's/^DUCKDB_RELEASE_VERSION=//p' "$sys/.duckdb-release")
if [ "$pinned" != "$version" ]; then
  echo "duckdb-prebuilt: libduckdb-sys pins DuckDB $pinned, this script $version; update both together" >&2
  exit 1
fi

mkdir -p "$dir"
dir="$(cd "$dir" && pwd)/$version-$asset"
if [ ! -d "$dir" ]; then
  tmp=$(mktemp -d "$dir.XXXXXX")
  trap 'rm -rf "$tmp"' EXIT
  archive="$tmp/duckdb-static-libs-$asset.tar.gz"
  curl -fsSL -o "$archive" "https://github.com/duckdb/duckdb/releases/download/$version/duckdb-static-libs-$asset.tar.gz"
  echo "$sha  $archive" | shasum -a 256 -c - >&2
  tar -xzf "$archive" -C "$tmp"
  rm "$archive"
  # Renamed last, so an interrupted download or extraction is never reused.
  mv "$tmp" "$dir"
fi

echo "DUCKDB_LIB_DIR=$dir"
echo "DUCKDB_INCLUDE_DIR=$dir"
echo "DUCKDB_STATIC=1"
