#!/bin/zsh
set -euo pipefail

ROOT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
LABEL="com.local.cloud-disk"
WEB_LABEL="com.local.cloud-disk.web"
PYTHON="$(command -v python3)"
LOG_FILE="$ROOT_DIR/.cloud-disk/daemon.log"

mkdir -p "$ROOT_DIR/.cloud-disk"
if ! launchctl list "$LABEL" >/dev/null 2>&1; then
  launchctl submit -l "$LABEL" -- /bin/zsh -lc \
    "cd '$ROOT_DIR' && exec '$PYTHON' -m cloud_disk run >> '$LOG_FILE' 2>&1"
fi
if ! launchctl list "$WEB_LABEL" >/dev/null 2>&1; then
  launchctl submit -l "$WEB_LABEL" -- /bin/zsh -lc \
    "cd '$ROOT_DIR' && exec '$PYTHON' -m cloud_disk web >> '$LOG_FILE' 2>&1"
fi
echo "cloud-disk 已启动"
echo "状态页：http://127.0.0.1:8765"
