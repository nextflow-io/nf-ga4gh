#!/usr/bin/env bash
# Gathers what build.mjs installs in the demo machine, into ./assets:
#
#   nextflow.jar   Nextflow's self-contained jar (NXF_VER, default 25.10.4)
#   nf-ga4gh.zip   the nf-ga4gh plugin, built from this checkout
#   funnel         Funnel for linux/arm64, built from source (FUNNEL_REF) with
#                  funnel/funnel-slim.patch and the funnel_slim tag: only the
#                  local backend, boltdb/badger and local/http/ftp storage
#   drs-lite       the demo's DRS server (drs/), for linux/arm64
#   sprocket       Sprocket for linux/arm64, a WDL engine, from its own image
#   compliance/    GA4GH's OpenAPI test runner (RUNNER_REF) with its TES tests,
#                  and the Python packages in compliance/requirements.txt
#
# Needs curl, git, Go 1.26+, Java 17+ (for the plugin build) and Python 3 with pip.
# A file already in ./assets is kept; delete it to fetch or build it again.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/.." && pwd)"
assets="$here/assets"
NXF_VER="${NXF_VER:-25.10.4}"
FUNNEL_REPO="${FUNNEL_REPO:-https://github.com/calypr/funnel}"
FUNNEL_REF="${FUNNEL_REF:-v0.11.8}"
# the commit that Funnel's own CI uses
RUNNER_REF="${RUNNER_REF:-bc3eb911e877521409348e0225852d072d4de196}"
# the layer of ghcr.io/stjude-rust-labs/sprocket:v0.35.0 (arm64) that has the program
SPROCKET_LAYER="${SPROCKET_LAYER:-45fb8f1f75df2d9f7e6034e71c68296c4a9d244b47a864de409ef06e026ceee8}"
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

if [ ! -s "$assets/sprocket" ]; then
  echo "== Sprocket, linux/arm64"
  image=stjude-rust-labs/sprocket
  token="$(curl -fsSL "https://ghcr.io/token?scope=repository:$image:pull" | python3 -c 'import json, sys; print(json.load(sys.stdin)["token"])')"
  curl -fsSL -H "Authorization: Bearer $token" -o "$assets/sprocket.tgz" "https://ghcr.io/v2/$image/blobs/sha256:$SPROCKET_LAYER"
  python3 - "$assets/sprocket.tgz" "$SPROCKET_LAYER" <<'PY'
import hashlib, sys
if hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest() != sys.argv[2]: sys.exit("Sprocket's download is not the one expected")
PY
  tar -xzOf "$assets/sprocket.tgz" opt/sprocket/bin/sprocket > "$assets/sprocket.part"
  chmod 755 "$assets/sprocket.part"
  mv "$assets/sprocket.part" "$assets/sprocket"
  rm "$assets/sprocket.tgz"
fi

if [ ! -d "$assets/compliance" ]; then
  echo "== OpenAPI test runner ${RUNNER_REF:0:7}"
  part="$assets/compliance.part"
  mkdir -p "$part"
  curl -fsSL "https://github.com/ga4gh/openapi-test-runner/archive/$RUNNER_REF.tar.gz" |
    tar -xz -C "$part" --strip-components 1 "openapi-test-runner-$RUNNER_REF"/{LICENSE,compliance_suite,docs/test_config,templates,tests}
  # for the machine's Python, not this one: compiled parts that don't fit it
  # are not loaded, and the packages have the same in Python
  python3 -m pip install -q --disable-pip-version-check --upgrade --target "$part/lib" --no-deps --no-compile \
    --only-binary=:all: --platform any --platform musllinux_1_2_aarch64 --python-version 3.14 \
    -r "$here/compliance/requirements.txt"
  mv "$part" "$assets/compliance"
fi

ls -l "$assets"
