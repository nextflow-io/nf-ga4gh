#!/usr/bin/env bash
# Checks that published files are registered with a DRS server, and can be read
# back by their drs:// URIs. See .github/workflows/drs.yml for what it needs.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
export PLUGIN_VERSION="${PLUGIN_VERSION:-$(cat "$here/../../VERSION")}" NXF_ANSI_LOG=false

nextflow run "$here/main.nf"
cat drs-publish.tsv
nextflow run "$here/main.nf" --index drs-publish.tsv | tee drs-publish.log
for line in 'greeting.txt: hello from DRS' 'one.txt: 1' 'two.txt: 2'; do
  grep -qFx "$line" drs-publish.log || { echo "missing: $line"; exit 1; }
done
[ "$(wc -l < drs-publish.tsv)" = 4 ] || { echo "expected 3 registered files"; exit 1; }
echo "Every registered file was read back"
