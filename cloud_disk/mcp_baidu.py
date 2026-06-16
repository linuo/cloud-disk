from __future__ import annotations

import json
import hashlib
import os
from datetime import datetime
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable
from urllib.parse import urlencode

from .baidu import BaiduApiError, normalize_remote_path
from .config import Config


FILE_API = "https://pan.baidu.com/rest/2.0/xpan/file"
MULTIMEDIA_API = "https://pan.baidu.com/rest/2.0/xpan/multimedia"


class McpBaiduClient:
    """Use Baidu's official local MCP tool for upload and REST for mkdir/verification."""

    def __init__(
        self,
        config: Config,
        should_cancel: Callable[[], bool] | None = None,
        logger: Callable[[str], None] | None = None,
    ):
        self.config = config
        self.should_cancel = should_cancel or (lambda: False)
        self.logger = logger or (lambda message: None)
        self._ensured_dirs = {"/"}
        self._state_lock = threading.RLock()
        # remote_dir -> {remote_file_path: (size, md5)}; built once per directory to
        # avoid re-listing large destinations for every file (see _directory_file_index).
        self._dir_snapshots: dict[str, dict[str, tuple[int, str]]] = {}
        self.uv = shutil.which("uv") or _first_existing("/opt/homebrew/bin/uv", "/usr/local/bin/uv")
        self.server_script = config.mcp_server_dir / "fileupload_tool.py"
        self.helper_script = Path(__file__).with_name("mcp_upload_helper.py")
        if not config.access_token:
            raise RuntimeError("Missing baidu.access_token in config.toml")
        if not self.uv:
            raise RuntimeError("uv is required to run Baidu's official MCP uploader")
        if not self.server_script.exists():
            raise RuntimeError(f"Missing Baidu MCP uploader: {self.server_script}")

    def upload_file(
        self, local_path: Path, remote_path: str, on_verifying: Callable[[], None] | None = None
    ) -> "Verification":
        self._check_cancelled()
        remote_path = normalize_remote_path(remote_path)
        remote_dir = str(PurePosixPath(remote_path).parent)
        self.ensure_directory(remote_dir)
        self._check_cancelled()
        env = os.environ.copy()
        env["BAIDU_NETDISK_ACCESS_TOKEN"] = self.config.access_token
        ca_bundles = list((self.config.mcp_server_dir / ".venv/lib").glob("python*/site-packages/certifi/cacert.pem"))
        if ca_bundles:
            env["SSL_CERT_FILE"] = str(ca_bundles[0])
            env["REQUESTS_CA_BUNDLE"] = str(ca_bundles[0])
        command = [
            self.uv,
            "--directory",
            str(self.config.mcp_server_dir),
            "run",
            "python",
            str(self.helper_script),
            str(self.server_script),
            str(local_path),
            remote_dir,
        ]
        result = self._run_command(command, env=env, timeout=24 * 60 * 60)
        if result.returncode != 0:
            raise BaiduApiError(self.redact(f"MCP upload process failed: {result.stderr.strip()}"))
        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise BaiduApiError(self.redact(f"MCP upload returned invalid JSON: {result.stdout!r}")) from error
        if payload.get("status") != "success":
            raise BaiduApiError(self.redact(f"MCP upload failed: {payload}"))
        if on_verifying:
            on_verifying()
        self._check_cancelled()
        expected_size = local_path.stat().st_size
        local_md5 = file_md5(local_path)
        fs_id = str(payload.get("fs_id") or "")
        verification = self.verify_upload(remote_path, fs_id, expected_size, local_md5)
        self._note_remote_file(remote_path, expected_size, local_md5)
        return verification

    def ensure_directory(self, remote_dir: str) -> None:
        with self._lock():
            path = PurePosixPath(normalize_remote_path(remote_dir))
            current = PurePosixPath("/")
            for part in path.parts[1:]:
                current /= part
                current_text = str(current)
                if current_text in self._ensured_dirs:
                    continue
                self._check_cancelled()
                self.logger(f"确认远端目录：{current_text}")
                payload = self._post_file("create", path=str(current), isdir="1", rtype="3")
                if int(payload.get("errno", 0)) not in (0, -8):
                    raise BaiduApiError(f"Failed to create directory {current}: {payload}")
                self._ensured_dirs.add(current_text)
                self.logger(f"远端目录可用：{current_text}")

    def list_directory(self, remote_dir: str, start: int = 0, limit: int = 200) -> dict[str, Any]:
        remote_dir = normalize_remote_path(remote_dir)
        start = max(0, int(start))
        limit = max(1, min(1000, int(limit)))
        request_limit = min(1000, limit + 1)
        if self._manifest_covers_directory(remote_dir):
            entries = self._manifest_directory_entries(remote_dir, start, request_limit)
            if entries:
                has_more = len(entries) > limit
                return {"path": remote_dir, "entries": entries[:limit], "has_more": has_more, "next_start": start + limit}
        try:
            payload = self._get_file(
                "list",
                dir=remote_dir,
                start=str(start),
                limit=str(request_limit),
                order="name",
                desc="0",
                web="1",
                curl_max_time=6,
                timeout=8,
                retries=0,
            )
        except subprocess.TimeoutExpired:
            self.logger(f"路径列表超时，改用 listall：{remote_dir}")
            try:
                # listall is the reliable fallback for large/slow directories, so give it a
                # generous budget (plus one retry) instead of the fast-fail probe timeout —
                # the user is waiting and would rather wait than get a "请稍后刷新" error.
                payload = self._get_multimedia(
                    "listall",
                    path=remote_dir,
                    recursion="0",
                    start=str(start),
                    limit=str(request_limit),
                    order="name",
                    desc="0",
                    web="1",
                    curl_max_time=45,
                    timeout=50,
                    retries=1,
                )
            except subprocess.TimeoutExpired:
                self.logger(f"listall 仍然超时，尝试使用上传清单缓存：{remote_dir}")
                entries = self._manifest_directory_entries(remote_dir, start, request_limit)
                if entries:
                    has_more = len(entries) > limit
                    return {"path": remote_dir, "entries": entries[:limit], "has_more": has_more, "next_start": start + limit}
                raise BaiduApiError(f"网盘目录列表超时：{remote_dir}。这个目录可能文件太多或百度接口响应慢，请稍后刷新。") from None
        entries = self._entries_from_payload(payload)
        has_more = len(entries) > limit
        return {"path": remote_dir, "entries": entries[:limit], "has_more": has_more, "next_start": start + limit}

    def create_directory(self, remote_dir: str) -> None:
        self.ensure_directory(remote_dir)

    def move_items(self, paths: list[str], destination_dir: str) -> dict[str, Any]:
        destination_dir = normalize_remote_path(destination_dir)
        filelist = []
        for path in paths:
            source = normalize_remote_path(path)
            filelist.append(
                {
                    "path": source,
                    "dest": destination_dir,
                    "newname": PurePosixPath(source).name,
                }
            )
        payload = self._filemanager("move", _async="0", filelist=json.dumps(filelist, ensure_ascii=False), ondup="fail")
        errno = int(payload.get("errno", 0))
        if errno != 0:
            raise BaiduApiError(describe_filemanager_error(payload))
        return payload

    def rename_item(self, path: str, new_name: str) -> dict[str, Any]:
        source = normalize_remote_path(path)
        payload = self._filemanager(
            "rename",
            _async="0",
            filelist=json.dumps([{"path": source, "newname": new_name}], ensure_ascii=False),
            ondup="fail",
        )
        if int(payload.get("errno", 0)) != 0:
            raise BaiduApiError(describe_filemanager_error(payload, "重命名"))
        return payload

    def delete_items(self, paths: list[str]) -> dict[str, Any]:
        filelist = [normalize_remote_path(path) for path in paths]
        payload = self._filemanager("delete", _async="0", filelist=json.dumps(filelist, ensure_ascii=False))
        if int(payload.get("errno", 0)) != 0:
            raise BaiduApiError(describe_filemanager_error(payload, "删除"))
        return payload

    def download_file(self, remote_path: str, local_path: Path) -> None:
        remote_path = normalize_remote_path(remote_path)
        if local_path.exists():
            raise FileExistsError(f"本地已存在同名项：{local_path.name}")
        entry = self.find_item(remote_path)
        if int(entry.get("isdir", 0)):
            raise BaiduApiError(f"不能直接下载目录文件：{remote_path}")
        fs_id = str(entry.get("fs_id") or "")
        if not fs_id:
            raise BaiduApiError(f"找不到网盘文件 fs_id：{remote_path}")
        meta = self.file_meta(fs_id)
        dlink = str(meta.get("dlink") or "")
        if not dlink:
            raise BaiduApiError(f"网盘文件没有可下载链接：{remote_path}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = local_path.with_name(local_path.name + ".cloud-disk-downloading")
        if temp_path.exists():
            temp_path.unlink()
        command = [
            "curl",
            "-sS",
            "-L",
            "--fail",
            "--connect-timeout",
            "10",
            "--max-time",
            "1800",
            "--user-agent",
            "pan.baidu.com",
            "-o",
            str(temp_path),
            f"{dlink}&access_token={self.config.access_token}",
        ]
        result = self._run_command(command, timeout=1800)
        if result.returncode != 0:
            if temp_path.exists():
                temp_path.unlink()
            raise BaiduApiError(self.redact(f"下载失败：{result.stderr.strip()}"))
        expected_size = int(meta.get("size", entry.get("size", 0)) or 0)
        if expected_size and temp_path.stat().st_size != expected_size:
            temp_path.unlink()
            raise BaiduApiError(f"下载校验失败：{remote_path}")
        temp_path.replace(local_path)

    def find_item(self, remote_path: str) -> dict[str, Any]:
        remote_path = normalize_remote_path(remote_path)
        if remote_path == "/":
            raise ValueError("不允许操作网盘根目录")
        path = PurePosixPath(remote_path)
        start = 0
        limit = 1000
        while True:
            payload = self._get_file("list", dir=str(path.parent), start=str(start), limit=str(limit))
            entries = payload.get("list", [])
            for entry in entries:
                if entry.get("path") == remote_path:
                    return entry
            if len(entries) < limit:
                break
            start += limit
        raise FileNotFoundError(f"网盘文件不存在：{remote_path}")

    def file_meta(self, fs_id: str) -> dict[str, Any]:
        payload = self._get_multimedia("filemetas", fsids=json.dumps([int(fs_id)]), dlink="1")
        entries = payload.get("list", [])
        if not entries:
            raise BaiduApiError(f"无法获取网盘文件信息：{fs_id}")
        return entries[0]

    def verify_upload(self, remote_path: str, fs_id: str, expected_size: int, local_md5: str) -> "Verification":
        # Prefer the authoritative fs_id returned by the MCP create step: filemetas is a
        # single O(1) request regardless of how many files the destination already holds.
        # Fall back to the directory-listing scan only when no fs_id is available.
        if not fs_id:
            return self.verify_file(remote_path, expected_size, local_md5)
        try:
            meta = self.file_meta(fs_id)
        except (BaiduApiError, subprocess.TimeoutExpired):
            return self.verify_file(remote_path, expected_size, local_md5)
        remote_size = int(meta.get("size", -1) or -1)
        if remote_size != expected_size:
            raise BaiduApiError(f"上传大小不一致 {remote_path}：远端 {remote_size}，本地 {expected_size}")
        remote_md5 = str(meta.get("md5") or "")
        comparable_md5 = bool(re.fullmatch(r"[0-9a-f]{32}", remote_md5))
        if comparable_md5 and remote_md5 != local_md5:
            raise BaiduApiError(f"Remote MD5 mismatch for {remote_path}")
        checksum = "MD5 一致" if comparable_md5 else "远端 MD5 不可直接比对"
        return Verification(
            fs_id=str(meta.get("fs_id") or fs_id),
            local_md5=local_md5,
            remote_md5=remote_md5,
            summary=f"官方 MCP 上传成功；按 fs_id 校验远端大小一致；{checksum}",
        )

    def verify_file(self, remote_path: str, expected_size: int, local_md5: str) -> "Verification":
        path = PurePosixPath(normalize_remote_path(remote_path))
        start = 0
        limit = 1000
        while True:
            payload = self._get_file("list", dir=str(path.parent), start=str(start), limit=str(limit))
            entries = payload.get("list", [])
            for entry in entries:
                if entry.get("path") == str(path) and int(entry.get("size", -1)) == expected_size:
                    remote_md5 = str(entry.get("md5") or "")
                    comparable_md5 = bool(re.fullmatch(r"[0-9a-f]{32}", remote_md5))
                    if comparable_md5 and remote_md5 != local_md5:
                        raise BaiduApiError(f"Remote MD5 mismatch for {remote_path}")
                    checksum = "MD5 一致" if comparable_md5 else "远端 MD5 不可直接比对"
                    return Verification(
                        fs_id=str(entry.get("fs_id") or ""),
                        local_md5=local_md5,
                        remote_md5=remote_md5,
                        summary=f"官方 MCP 上传成功；远端路径、大小一致；{checksum}",
                    )
            if len(entries) < limit:
                break
            start += limit
        raise BaiduApiError(f"Upload verification failed for {remote_path}")

    def remote_file_matches(self, remote_path: str, expected_size: int, local_path: Path | None = None) -> bool:
        """True only when the remote file is confirmed identical to the local one.

        Identical means: same size AND a comparable (32-hex) remote md5 that equals the
        local md5. Anything weaker — size mismatch, an md5 Baidu returns in a non-hex
        (obfuscated) form, or no local file to hash — returns False so the caller
        re-uploads and overwrites (rtype=3), never silently skipping changed content.
        Raises FileNotFoundError when no same-named remote file exists."""
        path = PurePosixPath(normalize_remote_path(remote_path))
        index = self._directory_file_index(str(path.parent))
        entry = index.get(str(path))
        if entry is None:
            raise FileNotFoundError(f"网盘文件不存在：{remote_path}")
        size, remote_md5 = entry
        if size != expected_size:
            return False
        if not re.fullmatch(r"[0-9a-f]{32}", remote_md5):
            return False
        if local_path is None:
            return False
        return remote_md5 == file_md5(local_path)

    def _directory_file_index(self, remote_dir: str) -> dict[str, tuple[int, str]]:
        """Return {remote_file_path: (size, md5)} for files directly under remote_dir.

        The first call for a directory pages through the full listing once and caches
        it; later lookups (skip/dedup checks for every uploaded file) reuse the cache
        instead of re-listing, which is what made large destinations time out."""
        remote_dir = normalize_remote_path(remote_dir)
        if not hasattr(self, "_dir_snapshots"):
            self._dir_snapshots = {}
        with self._lock():
            cached = self._dir_snapshots.get(remote_dir)
            if cached is not None:
                return cached
        index: dict[str, tuple[int, str]] = {}
        start = 0
        limit = 1000
        try:
            while True:
                payload = self._get_file("list", dir=remote_dir, start=str(start), limit=str(limit))
                entries = payload.get("list", [])
                for entry in entries:
                    if not int(entry.get("isdir", 0) or 0):
                        index[str(entry.get("path") or "")] = (
                            int(entry.get("size", -1) or -1),
                            str(entry.get("md5") or ""),
                        )
                if len(entries) < limit:
                    break
                start += limit
        except subprocess.TimeoutExpired:
            # Listing this directory is too slow to complete. Cache an empty snapshot so
            # we stop re-listing it for every file and just upload — Baidu's rtype=3 +
            # precreate md5 dedup avoids re-transferring content that already exists.
            self.logger(f"目录列表超时，跳过去重校验：{remote_dir}")
            with self._lock():
                self._dir_snapshots[remote_dir] = {}
                return self._dir_snapshots[remote_dir]
        with self._lock():
            self._dir_snapshots[remote_dir] = index
            return index

    def _note_remote_file(self, remote_path: str, size: int, md5: str) -> None:
        """Record a freshly uploaded file in the cached snapshot so subsequent dedup
        checks (and task re-runs) see it without re-listing the directory."""
        path = PurePosixPath(normalize_remote_path(remote_path))
        with self._lock():
            snapshot = self._dir_snapshots.get(str(path.parent))
            if snapshot is not None:
                snapshot[str(path)] = (int(size), md5)

    def _lock(self) -> threading.RLock:
        if not hasattr(self, "_state_lock"):
            self._state_lock = threading.RLock()
        return self._state_lock

    def _post_file(self, method: str, **fields: str) -> dict[str, Any]:
        url = f"{FILE_API}?{urlencode({'method': method, 'access_token': self.config.access_token})}"
        command = ["curl", "-sS", "-L", "--connect-timeout", "10", "--max-time", "45", url]
        for name, value in fields.items():
            command.extend(["--data-urlencode", f"{name}={value}"])
        return self._curl_json(command)

    def _get_file(
        self, method: str, curl_max_time: int = 180, timeout: int = 210, retries: int = 2, **fields: str
    ) -> dict[str, Any]:
        fields.update(method=method, access_token=self.config.access_token)
        return self._curl_json(
            ["curl", "-sS", "-L", "--connect-timeout", "10", "--max-time", str(curl_max_time), f"{FILE_API}?{urlencode(fields)}"],
            timeout=timeout,
            retries=retries,
        )

    def _get_multimedia(
        self, method: str, curl_max_time: int = 180, timeout: int = 210, retries: int = 2, **fields: str
    ) -> dict[str, Any]:
        fields.update(method=method, access_token=self.config.access_token)
        return self._curl_json(
            ["curl", "-sS", "-L", "--connect-timeout", "10", "--max-time", str(curl_max_time), f"{MULTIMEDIA_API}?{urlencode(fields)}"],
            timeout=timeout,
            retries=retries,
        )

    def _entries_from_payload(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        entries = []
        for entry in payload.get("list", []):
            entries.append(
                {
                    "path": entry.get("path", ""),
                    "name": entry.get("server_filename", ""),
                    "isdir": int(entry.get("isdir", 0)),
                    "size": int(entry.get("size", 0) or 0),
                    "server_mtime": int(entry.get("server_mtime", 0) or 0),
                    "fs_id": str(entry.get("fs_id", "")),
                }
            )
        entries.sort(key=lambda item: (0 if item["isdir"] else 1, item["name"].casefold()))
        return entries

    def _manifest_directory_entries(self, remote_dir: str, start: int = 0, limit: int = 200) -> list[dict[str, Any]]:
        entries, _ = self._manifest_directory_snapshot(remote_dir, start, limit)
        return entries

    def _manifest_covers_directory(self, remote_dir: str) -> bool:
        _, covered = self._manifest_directory_snapshot(remote_dir)
        return covered

    def _manifest_directory_snapshot(
        self, remote_dir: str, start: int = 0, limit: int = 200
    ) -> tuple[list[dict[str, Any]], bool]:
        if not hasattr(self, "config"):
            return [], False
        manifest_root = self.config.data_dir / "manual-upload-tasks"
        if not manifest_root.exists():
            return [], False
        prefix = "/" if remote_dir == "/" else f"{remote_dir.rstrip('/')}/"
        children: dict[str, dict[str, Any]] = {}
        covered = False
        for manifest_path in manifest_root.glob("*.json"):
            try:
                data = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            destination = normalize_remote_path(str(data.get("destination") or "/"))
            paths = data.get("paths", [])
            if isinstance(paths, list):
                for raw_path in paths:
                    upload_root = PurePosixPath(destination) / Path(str(raw_path)).name
                    upload_root_text = normalize_remote_path(str(upload_root))
                    if remote_dir == upload_root_text or remote_dir.startswith(f"{upload_root_text.rstrip('/')}/"):
                        covered = True
            files = data.get("files", {})
            if not isinstance(files, dict):
                continue
            for record in files.values():
                if not isinstance(record, dict) or record.get("status") not in {"uploaded", "skipped"}:
                    continue
                remote_path = str(record.get("remote_path") or "")
                if not remote_path.startswith(prefix) or remote_path == remote_dir:
                    continue
                relative = remote_path[len(prefix) :]
                if not relative:
                    continue
                name = relative.split("/", 1)[0]
                child_path = f"/{name}" if remote_dir == "/" else f"{remote_dir.rstrip('/')}/{name}"
                isdir = "/" in relative
                current = children.get(child_path)
                if current and int(current["isdir"]) >= int(isdir):
                    continue
                children[child_path] = {
                    "path": child_path,
                    "name": name,
                    "isdir": 1 if isdir else 0,
                    "size": 0 if isdir else int(record.get("size", 0) or 0),
                    "server_mtime": _manifest_mtime(record),
                    "fs_id": "",
                }
        entries = list(children.values())
        entries.sort(key=lambda item: (0 if item["isdir"] else 1, item["name"].casefold()))
        return entries[start : start + limit], covered

    def _filemanager(self, operation: str, **fields: str) -> dict[str, Any]:
        url = f"{FILE_API}?{urlencode({'method': 'filemanager', 'opera': operation, 'openapi': 'xpansdk', 'access_token': self.config.access_token})}"
        command = ["curl", "-sS", "-L", "--connect-timeout", "10", "--max-time", "45", url]
        for name, value in fields.items():
            command.extend(["--data-urlencode", f"{'async' if name == '_async' else name}={value}"])
        return self._curl_json(command)

    def _curl_json(self, command: list[str], timeout: int = 60, retries: int = 0) -> dict[str, Any]:
        attempt = 0
        while True:
            self._check_cancelled()
            try:
                result = self._run_command(command, timeout=timeout)
            except subprocess.TimeoutExpired:
                if attempt >= retries:
                    raise
                attempt += 1
                self.logger(f"请求超时，重试 {attempt}/{retries}")
                continue
            if result.returncode != 0:
                raise BaiduApiError(f"curl failed: {result.stderr.strip()}")
            try:
                return json.loads(result.stdout)
            except json.JSONDecodeError as error:
                raise BaiduApiError(f"Baidu API returned invalid JSON: {result.stdout!r}") from error

    def redact(self, message: str) -> str:
        return message.replace(self.config.access_token, "[REDACTED]")

    def _run_command(self, command: list[str], env: dict[str, str] | None = None, timeout: int = 60) -> subprocess.CompletedProcess[str]:
        # Stream stdout/stderr to temp files rather than PIPE. A large response (e.g. a
        # directory listing of ~190KB) overflows the ~64KB OS pipe buffer; since we only
        # drain the pipe after the process exits, curl blocks writing and never finishes —
        # a deadlock that surfaced as spurious timeouts on any big response. Files have no
        # such limit, so the poll loop below can still enforce timeout/cancellation safely.
        with tempfile.TemporaryFile() as out_file, tempfile.TemporaryFile() as err_file:
            process = subprocess.Popen(command, env=env, stdout=out_file, stderr=err_file)
            start = time.monotonic()
            while process.poll() is None:
                if self.should_cancel():
                    process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                    raise UploadCancelled("上传已取消")
                if time.monotonic() - start > timeout:
                    process.kill()
                    process.wait()
                    raise subprocess.TimeoutExpired(command, timeout)
                time.sleep(0.2)
            out_file.seek(0)
            err_file.seek(0)
            stdout = out_file.read().decode("utf-8", errors="replace")
            stderr = err_file.read().decode("utf-8", errors="replace")
            return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)

    def _check_cancelled(self) -> None:
        if self.should_cancel():
            raise UploadCancelled("上传已取消")


class Verification:
    def __init__(self, fs_id: str, local_md5: str, remote_md5: str, summary: str):
        self.fs_id = fs_id
        self.local_md5 = local_md5
        self.remote_md5 = remote_md5
        self.summary = summary


class UploadCancelled(Exception):
    pass


def _first_existing(*paths: str) -> str | None:
    return next((path for path in paths if Path(path).exists()), None)


def file_md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _manifest_mtime(record: dict[str, Any]) -> int:
    timestamp = str(record.get("updated_at") or "")
    if not timestamp:
        return 0
    try:
        return int(datetime.fromisoformat(timestamp).timestamp())
    except ValueError:
        return 0


def describe_filemanager_error(payload: dict[str, Any], operation: str = "移动") -> str:
    failed = [item for item in payload.get("info", []) if int(item.get("errno", 0) or 0) != 0]
    if failed:
        names = "、".join(PurePosixPath(str(item.get("path", ""))).name for item in failed[:3])
        suffix = " 等" if len(failed) > 3 else ""
        codes = {int(item.get("errno", 0) or 0) for item in failed}
        if -8 in codes:
            return f"目标目录已存在同名项：{names}{suffix}"
        return f"{operation}失败：{names}{suffix}（错误码：{', '.join(str(code) for code in sorted(codes))}）"
    errno = int(payload.get("errno", 0) or 0)
    return f"{operation}失败：百度网盘返回错误码 {errno}"
