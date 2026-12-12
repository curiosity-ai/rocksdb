#!/usr/bin/env bash
# Starts local emulators of the three object stores for tests/RocksDb.Managed.Cloud.Tests and prints the environment
# variables that enable the emulator test classes.
#
#   S3     moto (pip install 'moto[server]'), or any S3-compatible server: MinIO, LocalStack (set the endpoint yourself)
#   Azure  Azurite (npm install -g azurite)
#   GCS    fake-gcs-server (https://github.com/fsouza/fake-gcs-server/releases)
#
# Usage: eval "$(tools/cloud-emulators.sh start)"   ...   tools/cloud-emulators.sh stop
set -euo pipefail

STATE="${CLOUD_EMULATOR_DIR:-${TMPDIR:-/tmp}/rocksdb-cloud-emulators}"
S3_PORT="${S3_PORT:-9100}"
AZURE_PORT="${AZURE_PORT:-10000}"
GCS_PORT="${GCS_PORT:-4443}"

start() {
  mkdir -p "$STATE"
  if command -v moto_server >/dev/null; then
    moto_server -H 127.0.0.1 -p "$S3_PORT" >"$STATE/moto.log" 2>&1 & echo $! >"$STATE/moto.pid"
    echo "export ROCKSDB_CLOUD_S3_ENDPOINT=http://127.0.0.1:$S3_PORT"
  else
    echo "# moto_server not found: S3 emulator tests are skipped" >&2
  fi
  if command -v azurite-blob >/dev/null; then
    azurite-blob --silent --skipApiVersionCheck --blobHost 127.0.0.1 --blobPort "$AZURE_PORT" --location "$STATE/azurite" \
      >"$STATE/azurite.log" 2>&1 & echo $! >"$STATE/azurite.pid"
    echo "export ROCKSDB_CLOUD_AZURE_CONNECTION_STRING='DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:$AZURE_PORT/devstoreaccount1;'"
  else
    echo "# azurite-blob not found: Azure emulator tests are skipped" >&2
  fi
  local fgcs="${FAKE_GCS_SERVER:-$(command -v fake-gcs-server || true)}"
  if [ -n "$fgcs" ]; then
    "$fgcs" -scheme http -host 127.0.0.1 -port "$GCS_PORT" -backend memory -public-host "127.0.0.1:$GCS_PORT" \
      >"$STATE/fake-gcs.log" 2>&1 & echo $! >"$STATE/fake-gcs.pid"
    echo "export ROCKSDB_CLOUD_GCS_ENDPOINT=http://127.0.0.1:$GCS_PORT/storage/v1/"
  else
    echo "# fake-gcs-server not found (set FAKE_GCS_SERVER=/path/to/binary): GCS emulator tests are skipped" >&2
  fi
  sleep 2
}

stop() {
  for p in moto azurite fake-gcs; do
    if [ -f "$STATE/$p.pid" ]; then kill "$(cat "$STATE/$p.pid")" 2>/dev/null || true; rm -f "$STATE/$p.pid"; fi
  done
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  *) echo "usage: $0 start|stop" >&2; exit 2 ;;
esac
