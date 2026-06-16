#!/bin/zsh
set -euo pipefail

ROOT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$ROOT_DIR"

echo "== Python compile =="
python3 -m compileall -q cloud_disk tests

echo "== Unit tests =="
python3 -m unittest discover -s tests -v

echo "== JavaScript syntax =="
python3 - <<'PY'
from pathlib import Path
text = Path("cloud_disk/dashboard.py").read_text(encoding="utf-8")
start = text.find("<script>") + len("<script>")
end = text.find("</script>", start)
if start < len("<script>") or end < 0:
    raise SystemExit("Cannot find organizer script block")
Path("/tmp/cloud_disk_organizer.js").write_text(text[start:end], encoding="utf-8")
PY
node --check /tmp/cloud_disk_organizer.js
node --check electron/main.cjs

echo "== Secret/path scan =="
if rg -n "/Users/linuo" \
  -g '!config.toml' \
  -g '!vendor/**' \
  -g '!node_modules/**' \
  -g '!.cloud-disk/**' \
  -g '!staging/**' \
  -g '!inbox/**' \
  -g '!scripts/prepublish-check.sh' \
  .; then
  echo "Potential local machine path found. Review before publishing." >&2
  exit 1
fi

if rg -n -P "^\\s*(access_token|secret_key|app_key)\\s*=\\s*\\\"(?!\\\"|token\\\"|secret\\\"|key\\\"|\\[REDACTED\\]\\\"|你的 )[^\\\"]+\\\"" \
  -g '!config.toml' \
  -g '!config.example.toml' \
  -g '!README.md' \
  -g '!tests/**' \
  -g '!vendor/**' \
  -g '!node_modules/**' \
  -g '!.cloud-disk/**' \
  -g '!staging/**' \
  -g '!inbox/**' \
  -g '!scripts/prepublish-check.sh' \
  .; then
  echo "Potential secret value found. Review before publishing." >&2
  exit 1
fi

echo "Prepublish checks passed."
