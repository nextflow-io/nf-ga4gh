#!/bin/bash
# Reads a small open file from each of the public DRS servers in servers.csv, with
# the plugin of this checkout (run `make install` first). None needs an account.
# Each has a run of its own, as a file that can't be fetched ends the run.
set -euo pipefail
cd "$(dirname "$0")"
export PLUGIN_VERSION="${PLUGIN_VERSION:-$(tr -d '[:space:]' < ../../VERSION)}" NXF_ANSI_LOG=false
failed=()
while IFS=, read -r server md5 uri; do
  echo "== $server"
  nextflow run main.nf --uri "$uri" --md5 "$md5" < /dev/null || failed+=("$server")
done < <(tail -n +2 servers.csv)
echo
for server in "${failed[@]}"; do echo "Could not read from: $server"; done
[ ${#failed[@]} = 0 ] && echo "Read from every server"
