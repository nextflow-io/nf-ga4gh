#!/usr/bin/env bash
# Run the TES conformance pipeline against a TES server, then verify the
# result against the server's own view of every task.
#
# Usage: run.sh <tes-endpoint> [extra Nextflow options, e.g. -c s3.config]
#
# <tes-endpoint> is what goes into `tes.endpoint`: the base URL without the
# trailing `/v1`, e.g. http://localhost:8000 (Funnel) or
# http://localhost:8080/ga4gh/tes (TESK, Poiesis).
#
# Needs `nextflow` on the PATH with the nf-ga4gh plugin installed
# (`make install`); PLUGIN_VERSION defaults to the repository's VERSION.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
endpoint="${1:?usage: $0 <tes-endpoint> [nextflow options]}"
shift

export TES_ENDPOINT="${endpoint%/}"
export PLUGIN_VERSION="${PLUGIN_VERSION:-$(cat "$here/../../VERSION")}"
export NXF_ANSI_LOG=false

nextflow run "$here/main.nf" -c "$here/nextflow.config" "$@"
python3 "$here/verify.py" results/trace.tsv "$TES_ENDPOINT"
