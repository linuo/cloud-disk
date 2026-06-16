from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import tomllib


@dataclass(frozen=True)
class Config:
    app_key: str
    secret_key: str
    access_token: str
    redirect_uri: str
    remote_root: str
    mcp_server_dir: Path
    inbox: Path
    data_dir: Path
    staging_dir: Path
    stable_seconds: float
    poll_seconds: float
    retry_seconds: float
    retention_days: float

    @property
    def token_path(self) -> Path:
        return self.data_dir / "token.json"

    @property
    def state_path(self) -> Path:
        return self.data_dir / "state.json"

    @property
    def log_path(self) -> Path:
        return self.data_dir / "cloud-disk.log"

    @property
    def database_path(self) -> Path:
        return self.data_dir / "history.sqlite3"


def load_config(path: str | Path) -> Config:
    config_path = Path(path).expanduser().resolve()
    if not config_path.exists():
        raise SystemExit(f"Missing config file: {config_path}")

    with config_path.open("rb") as file:
        raw = tomllib.load(file)

    baidu = raw.get("baidu", {})
    watcher = raw.get("watcher", {})
    app_key = str(baidu.get("app_key", "")).strip()
    secret_key = str(baidu.get("secret_key", "")).strip()
    access_token = str(baidu.get("access_token", "")).strip()
    if not access_token and (not app_key or not secret_key):
        raise SystemExit("Fill access_token in config.toml first.")

    base_dir = config_path.parent
    inbox = _resolve(base_dir, watcher.get("inbox", "inbox"))
    remote_root = _normalize_remote_root(str(baidu.get("remote_root", "/")))
    return Config(
        app_key=app_key,
        secret_key=secret_key,
        access_token=access_token,
        redirect_uri=str(baidu.get("redirect_uri", "oob")).strip(),
        remote_root=remote_root,
        mcp_server_dir=_resolve(
            base_dir, baidu.get("mcp_server_dir", "vendor/baidu-netdisk-mcp/src/baidu-netdisk")
        ),
        inbox=inbox,
        data_dir=base_dir / ".cloud-disk",
        staging_dir=_resolve(base_dir, watcher.get("staging", "staging")),
        stable_seconds=float(watcher.get("stable_seconds", 10)),
        poll_seconds=float(watcher.get("poll_seconds", 2)),
        retry_seconds=float(watcher.get("retry_seconds", 60)),
        retention_days=float(watcher.get("retention_days", 7)),
    )


def _resolve(base_dir: Path, value: object) -> Path:
    path = Path(str(value)).expanduser()
    return path.resolve() if path.is_absolute() else (base_dir / path).resolve()


def _normalize_remote_root(value: str) -> str:
    value = "/" + value.strip().strip("/")
    return "/" if value == "/" else value
