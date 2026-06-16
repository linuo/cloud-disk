#!/bin/zsh
set -euo pipefail

LABEL="com.local.cloud-disk"
WEB_LABEL="com.local.cloud-disk.web"
if launchctl list "$LABEL" >/dev/null 2>&1 && launchctl list "$WEB_LABEL" >/dev/null 2>&1; then
  echo "cloud-disk 正在运行"
  echo "状态页：http://127.0.0.1:8765"
  exit 0
fi

echo "cloud-disk 未运行"
exit 1
