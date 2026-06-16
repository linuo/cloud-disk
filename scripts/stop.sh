#!/bin/zsh
set -euo pipefail

LABEL="com.local.cloud-disk"
WEB_LABEL="com.local.cloud-disk.web"
if ! launchctl list "$LABEL" >/dev/null 2>&1 && ! launchctl list "$WEB_LABEL" >/dev/null 2>&1; then
  echo "cloud-disk 未运行"
  exit 0
fi

launchctl remove "$LABEL"
launchctl remove "$WEB_LABEL" >/dev/null 2>&1 || true
echo "cloud-disk 已停止"
