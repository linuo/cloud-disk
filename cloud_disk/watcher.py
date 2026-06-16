from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
import shutil
import subprocess
import time
from typing import Iterator

from .baidu import join_remote_path
from .config import Config
from .history import HistoryStore
from .mcp_baidu import McpBaiduClient


@dataclass(frozen=True)
class Fingerprint:
    size: int
    mtime_ns: int

    @classmethod
    def from_path(cls, path: Path) -> "Fingerprint":
        stat = path.stat()
        return cls(size=stat.st_size, mtime_ns=stat.st_mtime_ns)


@dataclass
class PendingFile:
    fingerprint: Fingerprint
    stable_since: float
    retry_after: float = 0


class Watcher:
    def __init__(self, config: Config, client: McpBaiduClient | None = None):
        self.config = config
        self.client = client or McpBaiduClient(config)
        self.state = HistoryStore(config.database_path, config.state_path)
        self.pending: dict[Path, PendingFile] = {}

    def scan_once(self, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        self.cleanup_due_files()
        if self.state.is_paused():
            return
        current_files = set(iter_inbox_files(self.config.inbox))
        for relative_path in list(self.pending):
            if relative_path not in current_files:
                del self.pending[relative_path]

        for relative_path in sorted(current_files):
            local_path = self.config.inbox / relative_path
            try:
                fingerprint = Fingerprint.from_path(local_path)
            except FileNotFoundError:
                continue
            if self.state.already_verified(relative_path, fingerprint):
                self.pending.pop(relative_path, None)
                continue
            pending = self.pending.get(relative_path)
            if pending is None or pending.fingerprint != fingerprint:
                self.pending[relative_path] = PendingFile(fingerprint, now)
                self.state.mark_status(relative_path, fingerprint, "waiting_stable")
                continue
            if self.state.retry_requested(relative_path, fingerprint):
                pending.retry_after = 0
            if now < pending.retry_after or now - pending.stable_since < self.config.stable_seconds:
                continue
            remote_path = join_remote_path(self.config.remote_root, relative_path)
            try:
                logging.info("Uploading %s -> %s", local_path, remote_path)
                self.state.mark_status(relative_path, fingerprint, "uploading", remote_path)
                verification = self.client.upload_file(
                    local_path,
                    remote_path,
                    on_verifying=lambda: self.state.mark_status(relative_path, fingerprint, "verifying", remote_path),
                )
            except Exception as error:
                pending.retry_after = now + self.config.retry_seconds
                message = self.client.redact(str(error)) if hasattr(self.client, "redact") else str(error)
                self.state.mark_status(relative_path, fingerprint, "failed", remote_path, message)
                logging.error("Upload failed for %s; retry scheduled: %s", local_path, message)
                continue
            self.state.mark_verified(relative_path, fingerprint, remote_path, verification)
            self.pending.pop(relative_path, None)
            logging.info("Upload verified: %s", remote_path)
            try:
                staged_path = self.stage_file(local_path, relative_path)
            except Exception as error:
                message = str(error)
                self.state.mark_status(relative_path, fingerprint, "failed", remote_path, f"上传已校验，但移入暂存区失败：{message}")
                logging.error("Failed to stage %s: %s", local_path, message)
                continue
            cleanup_at = (datetime.now(timezone.utc) + timedelta(days=self.config.retention_days)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            self.state.mark_staged(relative_path, fingerprint, staged_path, cleanup_at)
            logging.info("Staged until %s: %s", cleanup_at, staged_path)

    def stage_file(self, local_path: Path, relative_path: Path) -> Path:
        target = self.config.staging_dir / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            raise RuntimeError(f"暂存区已存在同名文件：{target}")
        return Path(shutil.move(str(local_path), str(target)))

    def cleanup_due_files(self) -> None:
        for upload in self.state.due_staged_uploads():
            staged_path = Path(upload["staged_path"])
            if not staged_path.exists():
                self.state.mark_cleanup_failed(upload["id"], f"暂存文件不存在：{staged_path}")
                continue
            try:
                move_to_trash(staged_path)
            except Exception as error:
                self.state.mark_cleanup_failed(upload["id"], f"移入废纸篓失败：{error}")
                logging.error("Failed to trash %s: %s", staged_path, error)
                continue
            self.state.mark_trashed(upload["id"])
            remove_empty_parents(staged_path.parent, self.config.staging_dir)
            logging.info("Moved to Trash: %s", staged_path)


def iter_inbox_files(inbox: Path) -> Iterator[Path]:
    if not inbox.exists():
        return
    for path in inbox.rglob("*"):
        if path.is_file() and path.name != ".DS_Store":
            yield path.relative_to(inbox)


def move_to_trash(path: Path) -> None:
    script = 'tell application "Finder" to delete POSIX file ' + applescript_quote(str(path))
    result = subprocess.run(["osascript", "-e", script], capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "Finder 未完成操作")


def applescript_quote(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def remove_empty_parents(path: Path, stop: Path) -> None:
    while path != stop and path.is_relative_to(stop):
        try:
            path.rmdir()
        except OSError:
            return
        path = path.parent


def run(config: Config) -> None:
    config.inbox.mkdir(parents=True, exist_ok=True)
    config.data_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(config.log_path)],
    )
    watcher = Watcher(config)
    logging.info("Watching %s; remote root is %s", config.inbox, config.remote_root)
    try:
        while True:
            watcher.scan_once()
            time.sleep(config.poll_seconds)
    except KeyboardInterrupt:
        logging.info("Stopped")
