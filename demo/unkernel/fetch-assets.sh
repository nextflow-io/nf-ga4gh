#!/usr/bin/env bash
# Gathers what build.mjs installs in the demo machine, into ./assets:
#
#   nextflow.jar   Nextflow's self-contained jar (NXF_VER, default 25.10.4)
#   nf-ga4gh.zip   the nf-ga4gh plugin, built from this checkout
#   funnel         Funnel for linux/arm64, built from source (FUNNEL_REF) with
#                  funnel/funnel-slim.patch and the funnel_slim tag: only the
#                  local backend, boltdb/badger and local/http/ftp storage
#   drs-lite       the demo's DRS server (drs/), for linux/arm64
#
# Needs curl, git, Go 1.26+ and Java 17+ (for the plugin build).
# A file already in ./assets is kept; delete it to fetch or build it again.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
assets="$here/assets"
NXF_VER="${NXF_VER:-25.10.4}"
FUNNEL_REPO="${FUNNEL_REPO:-https://github.com/calypr/funnel}"
FUNNEL_REF="${FUNNEL_REF:-v0.11.8}"
mkdir -p "$assets"

if [ ! -s "$assets/nextflow.jar" ]; then
  echo "== Nextflow $NXF_VER"
  curl -fsSL -o "$assets/nextflow.jar.part" \
    "https://www.nextflow.io/releases/v$NXF_VER/nextflow-$NXF_VER-one.jar"
  mv "$assets/nextflow.jar.part" "$assets/nextflow.jar"
fi

if [ ! -s "$assets/nf-ga4gh.zip" ]; then
  version="$(cat "$repo/VERSION")"
  echo "== nf-ga4gh $version (from $repo)"
  (cd "$repo" && ./gradlew -q assemble)
  cp "$repo/build/distributions/nf-ga4gh-$version.zip" "$assets/nf-ga4gh.zip"
  echo "$version" > "$assets/nf-ga4gh.version"
fi

if [ ! -s "$assets/funnel" ]; then
  echo "== Funnel $FUNNEL_REF, slim, linux/arm64"
  src="$(mktemp -d)"
  trap 'rm -rf "$src"' EXIT
  git -c advice.detachedHead=false clone -q --depth 1 --branch "$FUNNEL_REF" "$FUNNEL_REPO" "$src/funnel"
  git -C "$src/funnel" apply "$here/funnel/funnel-slim.patch"
  (cd "$src/funnel" && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
    go build -tags funnel_slim -trimpath -ldflags "-s -w" -o "$assets/funnel" .)
fi

if [ ! -s "$assets/drs-lite" ]; then
  echo "== drs-lite, linux/arm64"
  (cd "$here/drs" && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
    go build -trimpath -ldflags "-s -w" -o "$assets/drs-lite" .)
fi

ls -l "$assets"
