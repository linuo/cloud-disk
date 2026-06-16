from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import hashlib
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
from pathlib import Path
from pathlib import PurePosixPath
import shutil
import subprocess
import threading
import time
from typing import Callable
from urllib.parse import parse_qs, urlparse

from .config import Config
from .history import HistoryStore
from .mcp_baidu import BaiduApiError, McpBaiduClient, UploadCancelled
from .watcher import Fingerprint, move_to_trash


HOST = "127.0.0.1"
PORT = 8765
UPLOAD_TASK_SCHEMA = 1
UPLOAD_CONCURRENCY = 5


class UploadJob:
    def __init__(
        self,
        job_id: str,
        paths: list[str],
        destination: str,
        stage_after_upload: bool,
        config: Config,
        manifest_path: Path,
    ):
        self.job_id = job_id
        self.paths = paths
        self.destination = destination
        self.stage_after_upload = stage_after_upload
        self.config = config
        self.manifest_path = manifest_path
        self.cancel_event = threading.Event()
        self.lock = threading.Lock()
        self.status = "running"
        self.message = "准备上传..."
        self.current = ""
        self.done_files = 0
        self.total_files = 0
        self.skipped_files = 0
        self.failed_files = 0
        self.results: list[dict[str, str]] = []
        self.file_failures: list[dict[str, str]] = []
        self.row_statuses = {path: "等待上传..." for path in paths}
        self.started_at = datetime.now(timezone.utc)
        self.finished_at: datetime | None = None

    def snapshot(self) -> dict[str, object]:
        with self.lock:
            return {
                "job_id": self.job_id,
                "status": self.status,
                "message": self.message,
                "current": self.current,
                "done_files": self.done_files,
                "total_files": self.total_files,
                "skipped_files": self.skipped_files,
                "failed_files": self.failed_files,
                "results": list(self.results),
                "file_failures": list(self.file_failures[-20:]),
                "row_statuses": dict(self.row_statuses),
                "started_at": self.started_at.isoformat(),
                "finished_at": self.finished_at.isoformat() if self.finished_at else "",
                "manifest_path": str(self.manifest_path),
            }

    def update(self, **fields: object) -> None:
        with self.lock:
            for key, value in fields.items():
                setattr(self, key, value)

    def set_row_status(self, path: str, status: str) -> None:
        with self.lock:
            self.row_statuses[path] = status

    def add_result(self, result: dict[str, str]) -> None:
        with self.lock:
            self.results.append(result)

    def add_file_failure(self, failure: dict[str, str]) -> None:
        with self.lock:
            self.file_failures.append(failure)
            self.failed_files = len(self.file_failures)

    def file_started(self, root_path: str, source: Path) -> int:
        with self.lock:
            index = self.done_files + 1
            self.message = f"{index}/{self.total_files}：上传 {source.name}"
            self.current = str(source)
            self.row_statuses[root_path] = f"上传中 {index}/{self.total_files}..."
            return index

    def file_verifying(self, root_path: str, source: Path) -> int:
        with self.lock:
            index = self.done_files + 1
            self.message = f"{index}/{self.total_files}：校验 {source.name}"
            self.current = str(source)
            self.row_statuses[root_path] = f"校验中 {index}/{self.total_files}..."
            return index

    def file_done(self, root_path: str, source: Path, skipped: bool = False) -> int:
        with self.lock:
            self.done_files += 1
            if skipped:
                self.skipped_files += 1
            action = "跳过" if skipped else "已完成"
            self.message = f"{self.done_files}/{self.total_files}：{action} {source.name}"
            self.current = str(source)
            if skipped:
                self.row_statuses[root_path] = f"已完成 {self.done_files}/{self.total_files}，跳过 {self.skipped_files}"
            else:
                self.row_statuses[root_path] = f"已上传 {self.done_files}/{self.total_files}"
            return self.done_files

    def file_failed(self, root_path: str, source: Path, failure: dict[str, str]) -> int:
        with self.lock:
            self.file_failures.append(failure)
            self.failed_files = len(self.file_failures)
            self.done_files += 1
            self.message = f"{self.done_files}/{self.total_files}：失败 {source.name}"
            self.current = str(source)
            self.row_statuses[root_path] = f"已处理 {self.done_files}/{self.total_files}，失败 {self.failed_files}"
            return self.done_files

    def cancel(self) -> None:
        self.cancel_event.set()
        self.update(message="正在取消...")


def run_dashboard(config: Config) -> None:
    config.data_dir.mkdir(parents=True, exist_ok=True)
    handler = build_handler(config)
    print(f"cloud-disk 状态页：http://{HOST}:{PORT}")
    ThreadingHTTPServer((HOST, PORT), handler).serve_forever()


def build_handler(config: Config) -> type[BaseHTTPRequestHandler]:
    upload_jobs: dict[str, UploadJob] = {}
    upload_jobs_lock = threading.Lock()

    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/":
                return self._send(HTTPStatus.OK, DASHBOARD_HTML, "text/html; charset=utf-8")
            if parsed.path == "/organizer":
                return self._send(HTTPStatus.OK, ORGANIZER_HTML, "text/html; charset=utf-8")
            if parsed.path == "/api/status":
                query = parse_qs(parsed.query)
                status = query.get("status", ["all"])[0]
                with_store(lambda store: self._json({"summary": store.summary(), "uploads": store.list_uploads(status)}))
                return
            if parsed.path == "/api/netdisk/list":
                query = parse_qs(parsed.query)
                path = query.get("path", ["/"])[0]
                start = int(query.get("start", ["0"])[0])
                limit = int(query.get("limit", ["100"])[0])
                try:
                    return self._json(McpBaiduClient(config).list_directory(path, start=start, limit=limit))
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/list":
                query = parse_qs(parsed.query)
                path = query.get("path", ["~/0.common"])[0]
                show_hidden = query.get("show_hidden", ["0"])[0] == "1"
                try:
                    return self._json(list_local_directory(path, show_hidden))
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/preview":
                query = parse_qs(parsed.query)
                path = query.get("path", [""])[0]
                try:
                    return self._json(preview_local_file(config, path))
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/file":
                query = parse_qs(parsed.query)
                path = query.get("path", [""])[0]
                try:
                    source = resolve_local_file(path)
                    return self._send_file(source)
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/preview-cache":
                query = parse_qs(parsed.query)
                name = query.get("name", [""])[0]
                try:
                    source = resolve_preview_cache_file(config, name)
                    return self._send_file(source)
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/upload-status":
                query = parse_qs(parsed.query)
                job_id = query.get("id", [""])[0]
                with upload_jobs_lock:
                    job = upload_jobs.get(job_id)
                if not job:
                    return self._json({"error": "上传任务不存在"}, HTTPStatus.NOT_FOUND)
                return self._json({"ok": True, "job": job.snapshot()})
            if parsed.path == "/api/local/upload-failures":
                query = parse_qs(parsed.query)
                job_id = query.get("id", [""])[0]
                try:
                    text = upload_failure_report(config, job_id)
                    return self._send(HTTPStatus.OK, text, "text/plain; charset=utf-8")
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            self._json({"error": "not found"}, HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/api/pause":
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length) or b"{}")
                with_store(lambda store: store.set_paused(bool(payload.get("paused"))))
                return self._json({"ok": True})
            if parsed.path.startswith("/api/retry/"):
                try:
                    upload_id = int(parsed.path.rsplit("/", 1)[1])
                except ValueError:
                    return self._json({"error": "invalid id"}, HTTPStatus.BAD_REQUEST)
                result: list[bool] = []
                with_store(lambda store: result.append(store.request_retry(upload_id)))
                return self._json({"ok": bool(result and result[0])})
            if parsed.path.startswith("/api/delete/"):
                try:
                    upload_id = int(parsed.path.rsplit("/", 1)[1])
                except ValueError:
                    return self._json({"error": "invalid id"}, HTTPStatus.BAD_REQUEST)
                result: list[bool] = []
                with_store(lambda store: result.append(store.delete_upload(upload_id)))
                return self._json({"ok": bool(result and result[0])})
            if parsed.path == "/api/open-inbox":
                subprocess.Popen(["open", str(config.inbox)])
                return self._json({"ok": True})
            if parsed.path == "/api/netdisk/mkdir":
                payload = self._read_json_body()
                try:
                    target = join_remote(payload.get("path", "/"), payload.get("name", ""))
                    McpBaiduClient(config).create_directory(target)
                    return self._json({"ok": True, "path": target})
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/netdisk/move":
                payload = self._read_json_body()
                paths = [str(path) for path in payload.get("paths", [])]
                destination = str(payload.get("destination", "/"))
                if not paths:
                    return self._json({"error": "请选择要移动的文件或文件夹"}, HTTPStatus.BAD_REQUEST)
                try:
                    result = McpBaiduClient(config).move_items(paths, destination)
                    return self._json({"ok": True, "result": result})
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/netdisk/rename":
                payload = self._read_json_body()
                try:
                    path = normalize_remote_item_path(payload.get("path", ""))
                    new_name = validate_remote_name(payload.get("new_name", ""))
                    result = McpBaiduClient(config).rename_item(path, new_name)
                    return self._json({"ok": True, "result": result})
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/netdisk/delete":
                payload = self._read_json_body()
                try:
                    paths = [normalize_remote_item_path(path) for path in payload.get("paths", [])]
                    if not paths:
                        raise ValueError("请选择要删除的文件或文件夹")
                    result = McpBaiduClient(config).delete_items(paths)
                    return self._json({"ok": True, "result": result})
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/netdisk/download":
                payload = self._read_json_body()
                try:
                    paths = [normalize_remote_item_path(path) for path in payload.get("paths", [])]
                    destination = str(payload.get("destination", ""))
                    delete_after_download = bool(payload.get("delete_after_download"))
                    if not paths:
                        raise ValueError("请选择要下载的网盘文件或文件夹")
                    results = download_netdisk_items(config, paths, destination, delete_after_download)
                    return self._json({"ok": True, "results": results})
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/upload":
                payload = self._read_json_body()
                paths = [str(path) for path in payload.get("paths", [])]
                destination = str(payload.get("destination", "/"))
                stage_after_upload = bool(payload.get("stage_after_upload"))
                if not paths:
                    return self._json({"error": "请选择要上传的本地文件或文件夹"}, HTTPStatus.BAD_REQUEST)
                try:
                    manifest_path = upload_manifest_path(config, paths, destination, stage_after_upload)
                    job_id = manifest_path.stem
                    with upload_jobs_lock:
                        existing = upload_jobs.get(job_id)
                    if existing and existing.status == "running":
                        return self._json({"error": "这个上传任务已经在运行中"}, HTTPStatus.BAD_REQUEST)
                    job = UploadJob(job_id, paths, destination, stage_after_upload, config, manifest_path)
                    with upload_jobs_lock:
                        upload_jobs[job_id] = job
                    thread = threading.Thread(target=run_upload_job, args=(job,), daemon=True)
                    thread.start()
                    return self._json({"ok": True, "job_id": job_id})
                except Exception as error:
                    return self._json({"error": redact_error(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/upload-cancel":
                payload = self._read_json_body()
                job_id = str(payload.get("job_id", ""))
                with upload_jobs_lock:
                    job = upload_jobs.get(job_id)
                if not job:
                    return self._json({"error": "上传任务不存在"}, HTTPStatus.NOT_FOUND)
                job.cancel()
                manual_log(config, f"取消手动上传任务 {job_id}")
                return self._json({"ok": True})
            if parsed.path == "/api/local/trash":
                payload = self._read_json_body()
                paths = [str(path) for path in payload.get("paths", [])]
                if not paths:
                    return self._json({"error": "请选择要放入回收站的本地文件或文件夹"}, HTTPStatus.BAD_REQUEST)
                try:
                    return self._json({"ok": True, "results": trash_local_items(paths)})
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/paste":
                payload = self._read_json_body()
                paths = [str(path) for path in payload.get("paths", [])]
                destination = str(payload.get("destination", ""))
                operation = str(payload.get("operation", "copy"))
                if not paths:
                    return self._json({"error": "剪贴板为空"}, HTTPStatus.BAD_REQUEST)
                try:
                    return self._json({"ok": True, "results": paste_local_items(paths, destination, operation)})
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/create":
                payload = self._read_json_body()
                try:
                    path = create_local_item(payload.get("directory", ""), str(payload.get("kind", "folder")))
                    return self._json({"ok": True, "path": str(path)})
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/rename":
                payload = self._read_json_body()
                try:
                    path = rename_local_item(payload.get("path", ""), payload.get("new_name", ""))
                    return self._json({"ok": True, "path": str(path)})
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            if parsed.path == "/api/local/open":
                payload = self._read_json_body()
                try:
                    source = resolve_local_file(payload.get("path", ""))
                    subprocess.Popen(["open", str(source)])
                    return self._json({"ok": True})
                except Exception as error:
                    return self._json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            self._json({"error": "not found"}, HTTPStatus.NOT_FOUND)

        def log_message(self, format: str, *args: object) -> None:
            return

        def _json(self, payload: object, status: HTTPStatus = HTTPStatus.OK) -> None:
            self._send(status, json.dumps(payload, ensure_ascii=False), "application/json; charset=utf-8")

        def _read_json_body(self) -> dict[str, object]:
            length = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(length) or b"{}")

        def _send(self, status: HTTPStatus, body: str, content_type: str) -> None:
            encoded = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(encoded)

        def _send_file(self, path: Path) -> None:
            content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(path.stat().st_size))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            with path.open("rb") as file:
                shutil.copyfileobj(file, self.wfile, length=1024 * 1024)

    def with_store(action: object) -> None:
        store = HistoryStore(config.database_path, config.state_path)
        try:
            action(store)
        finally:
            store.close()

    def run_upload_job(job: UploadJob) -> None:
        manual_log(config, f"开始手动上传任务 {job.job_id}：{len(job.paths)} 个选择项 -> {job.destination}")
        try:
            results = upload_local_items(
                config,
                job.paths,
                job.destination,
                job.stage_after_upload,
                job=job,
            )
            failed = sum(1 for result in results if result["status"] in {"failed", "partial"})
            status = "failed" if failed else "completed"
            message = f"完成，{failed} 项失败" if failed else "上传完成"
            job.update(status=status, message=message, results=results, finished_at=datetime.now(timezone.utc))
            manual_log(config, f"结束手动上传任务 {job.job_id}：{message}")
        except UploadCancelled:
            with job.lock:
                for path, status in list(job.row_statuses.items()):
                    if "上传" in status or "校验" in status or "等待" in status:
                        job.row_statuses[path] = "已取消"
            job.update(status="cancelled", message="上传已取消", finished_at=datetime.now(timezone.utc))
            manual_log(config, f"手动上传任务已取消 {job.job_id}")
        except Exception as error:
            message = redact_error(error)
            job.update(status="failed", message="错误：" + message, finished_at=datetime.now(timezone.utc))
            manual_log(config, f"手动上传任务失败 {job.job_id}：{message}")

    return DashboardHandler


def join_remote(base: object, name: object) -> str:
    clean_name = str(name).strip().strip("/")
    if not clean_name:
        raise ValueError("目录名不能为空")
    if "/" in clean_name:
        raise ValueError("目录名不能包含 /")
    base_path = "/" + str(base).strip().strip("/")
    return f"/{clean_name}" if base_path == "/" else f"{base_path}/{clean_name}"


def validate_remote_name(name: object) -> str:
    clean_name = str(name).strip()
    if not clean_name:
        raise ValueError("名称不能为空")
    if "/" in clean_name:
        raise ValueError("名称不能包含 /")
    return clean_name


def normalize_remote_item_path(path: object) -> str:
    normalized = normalize_destination(path)
    if normalized == "/":
        raise ValueError("不允许操作网盘根目录")
    return normalized


def list_local_directory(raw_path: object, show_hidden: bool = False) -> dict[str, object]:
    path = Path(str(raw_path)).expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"本地目录不存在：{path}")
    if not path.is_dir():
        raise NotADirectoryError(f"不是本地目录：{path}")
    entries = []
    for entry in path.iterdir():
        if not show_hidden and entry.name.startswith("."):
            continue
        try:
            stat = entry.stat()
        except OSError:
            continue
        entries.append(
            {
                "path": str(entry),
                "name": entry.name,
                "isdir": 1 if entry.is_dir() else 0,
                "size": 0 if entry.is_dir() else int(stat.st_size),
                "server_mtime": int(stat.st_mtime),
                "source": "local",
            }
        )
    entries.sort(key=lambda item: (0 if item["isdir"] else 1, str(item["name"]).casefold()))
    return {"path": str(path), "entries": entries, "source": "local"}


def resolve_local_file(raw_path: object) -> Path:
    path = Path(str(raw_path)).expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"本地文件不存在：{path}")
    if not path.is_file():
        raise ValueError(f"不是文件：{path}")
    return path


def preview_local_file(config: Config, raw_path: object) -> dict[str, object]:
    source = resolve_local_file(raw_path)
    suffix = source.suffix.lower()
    mime_type = mimetypes.guess_type(source.name)[0] or "application/octet-stream"
    base = {"name": source.name, "path": str(source), "mime": mime_type, "size": source.stat().st_size}
    file_url = "/api/local/file?path=" + quote_path(source)
    if mime_type.startswith("image/"):
        return {**base, "kind": "image", "url": file_url}
    if mime_type == "application/pdf":
        return {**base, "kind": "pdf", "url": file_url}
    if mime_type.startswith("video/"):
        return {**base, "kind": "video", "url": file_url}
    if mime_type.startswith("audio/"):
        return {**base, "kind": "audio", "url": file_url}
    if suffix in {".txt", ".md", ".json", ".csv", ".log", ".yaml", ".yml", ".toml", ".xml", ".html", ".css", ".js", ".py"}:
        content = source.read_text(encoding="utf-8", errors="replace")[:200_000]
        truncated = source.stat().st_size > len(content.encode("utf-8", errors="ignore"))
        return {**base, "kind": "text", "content": content, "truncated": truncated}
    if suffix in {".ppt", ".pptx", ".key"}:
        thumbnail = quicklook_thumbnail(config, source)
        return {**base, "kind": "quicklook-image", "url": "/api/local/preview-cache?name=" + quote_path(thumbnail.name)}
    return {**base, "kind": "unsupported", "message": "暂不支持浏览器内预览，可使用“打开”调用系统默认应用。"}


def quicklook_thumbnail(config: Config, source: Path) -> Path:
    qlmanage = shutil.which("qlmanage") or "/usr/bin/qlmanage"
    if not Path(qlmanage).exists():
        raise RuntimeError("当前系统没有 qlmanage，无法生成 Quick Look 预览")
    stat = source.stat()
    digest = hashlib.sha256(f"{source}:{stat.st_mtime_ns}:{stat.st_size}".encode("utf-8")).hexdigest()[:24]
    cache_dir = config.data_dir / "previews"
    cache_dir.mkdir(parents=True, exist_ok=True)
    output = cache_dir / f"{digest}.png"
    if output.exists():
        return output
    subprocess.run([qlmanage, "-t", "-s", "1600", "-o", str(cache_dir), str(source)], capture_output=True, text=True, timeout=45)
    generated = cache_dir / f"{source.name}.png"
    if not generated.exists():
        raise RuntimeError("Quick Look 没有生成可用预览")
    generated.replace(output)
    return output


def resolve_preview_cache_file(config: Config, name: object) -> Path:
    clean_name = Path(str(name)).name
    path = (config.data_dir / "previews" / clean_name).resolve()
    cache_root = (config.data_dir / "previews").resolve()
    if cache_root not in path.parents:
        raise ValueError("预览缓存路径无效")
    if not path.exists() or not path.is_file():
        raise FileNotFoundError("预览缓存不存在")
    return path


def quote_path(path: object) -> str:
    from urllib.parse import quote

    return quote(str(path), safe="")


def manual_log(config: Config, message: str) -> None:
    config.data_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with (config.data_dir / "manual-upload.log").open("a", encoding="utf-8") as file:
        file.write(f"{timestamp} {message}\n")


def upload_manifest_path(config: Config, raw_paths: list[str], destination: str, stage_after_upload: bool) -> Path:
    normalized_paths = [str(Path(raw_path).expanduser().resolve()) for raw_path in raw_paths]
    payload = {
        "paths": normalized_paths,
        "destination": normalize_destination(destination),
        "stage_after_upload": bool(stage_after_upload),
    }
    digest = hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()[:20]
    return config.data_dir / "manual-upload-tasks" / f"{digest}.json"


def load_upload_manifest(path: Path, raw_paths: list[str], destination: str, stage_after_upload: bool) -> dict[str, object]:
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if int(data.get("schema", 0)) == UPLOAD_TASK_SCHEMA:
                data.setdefault("files", {})
                return data
        except (OSError, json.JSONDecodeError):
            pass
    return {
        "schema": UPLOAD_TASK_SCHEMA,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "updated_at": "",
        "paths": [str(Path(raw_path).expanduser().resolve()) for raw_path in raw_paths],
        "destination": normalize_destination(destination),
        "stage_after_upload": bool(stage_after_upload),
        "files": {},
    }


def save_upload_manifest(path: Path, data: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data["updated_at"] = datetime.now(timezone.utc).isoformat()
    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    temp_path.replace(path)


def manifest_files(data: dict[str, object]) -> dict[str, dict[str, object]]:
    files = data.setdefault("files", {})
    if not isinstance(files, dict):
        data["files"] = {}
        return data["files"]  # type: ignore[return-value]
    return files  # type: ignore[return-value]


def update_manifest_file(path: Path, data: dict[str, object], local_path: Path, **fields: object) -> None:
    files = manifest_files(data)
    record = files.setdefault(str(local_path), {})
    record.update(fields)
    record["updated_at"] = datetime.now(timezone.utc).isoformat()
    save_upload_manifest(path, data)


def update_manifest_file_safe(
    lock: threading.Lock | None,
    path: Path,
    data: dict[str, object],
    local_path: Path,
    **fields: object,
) -> None:
    if lock is None:
        update_manifest_file(path, data, local_path, **fields)
        return
    with lock:
        update_manifest_file(path, data, local_path, **fields)


def manifest_record_safe(
    lock: threading.Lock | None,
    data: dict[str, object] | None,
    local_path: Path,
) -> dict[str, object]:
    if data is None:
        return {}
    if lock is None:
        return dict(manifest_files(data).get(str(local_path), {}))
    with lock:
        return dict(manifest_files(data).get(str(local_path), {}))


def upload_failure_report(config: Config, job_id: object) -> str:
    clean_id = str(job_id).strip()
    if not clean_id or any(char in clean_id for char in "/\\"):
        raise ValueError("上传任务 ID 无效")
    manifest_root = (config.data_dir / "manual-upload-tasks").resolve()
    manifest_path = (manifest_root / f"{clean_id}.json").resolve()
    if manifest_root not in manifest_path.parents:
        raise ValueError("上传任务路径无效")
    if not manifest_path.exists():
        raise FileNotFoundError("上传任务清单不存在")
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    failures = [
        (local_path, record)
        for local_path, record in manifest_files(data).items()
        if record.get("status") == "failed"
    ]
    lines = [
        f"任务：{clean_id}",
        f"目标目录：{data.get('destination', '')}",
        f"失败文件数：{len(failures)}",
        "",
    ]
    for local_path, record in failures:
        lines.append(f"{local_path}")
        lines.append(f"  远端：{record.get('remote_path', '')}")
        lines.append(f"  原因：{record.get('message', '')}")
        lines.append("")
    return "\n".join(lines)


def collect_upload_plan(raw_paths: list[str], destination: str) -> list[dict[str, object]]:
    plan: list[dict[str, object]] = []
    for raw_path in raw_paths:
        source = Path(raw_path).expanduser().resolve()
        if not source.exists():
            raise FileNotFoundError(f"本地文件不存在：{source}")
        if source.name == ".DS_Store":
            continue
        if source.is_file():
            plan.append(
                {
                    "root": source,
                    "source": source,
                    "remote_path": join_remote_path(destination, source.name),
                }
            )
            continue
        if not source.is_dir():
            raise ValueError(f"不是普通文件或目录：{source}")
        files = [path for path in source.rglob("*") if path.is_file() and path.name != ".DS_Store"]
        if not files:
            plan.append(
                {
                    "root": source,
                    "source": None,
                    "remote_path": join_remote_path(destination, source.name),
                    "empty_dir": True,
                }
            )
            continue
        for file_path in files:
            remote_relative = PurePosixPath(source.name) / file_path.relative_to(source).as_posix()
            plan.append(
                {
                    "root": source,
                    "source": file_path,
                    "remote_path": join_remote_path(destination, remote_relative.as_posix()),
                }
            )
    return plan


def upload_local_items(
    config: Config,
    raw_paths: list[str],
    destination: str,
    stage_after_upload: bool,
    job: UploadJob | None = None,
) -> list[dict[str, str]]:
    client = McpBaiduClient(
        config,
        should_cancel=(job.cancel_event.is_set if job else None),
        logger=(lambda message: manual_log(config, f"任务 {job.job_id} {message}") if job else None),
    )
    results: list[dict[str, str]] = []
    destination = normalize_destination(destination)
    manifest_path = job.manifest_path if job else upload_manifest_path(config, raw_paths, destination, stage_after_upload)
    manifest = load_upload_manifest(manifest_path, raw_paths, destination, stage_after_upload)
    manifest_lock = threading.Lock()
    upload_plan = collect_upload_plan(raw_paths, destination)
    files_by_root: dict[str, int] = {}
    completed_by_root: dict[str, int] = {}
    for item in upload_plan:
        root = str(item["root"])
        if item.get("empty_dir"):
            files_by_root.setdefault(root, 0)
            continue
        files_by_root[root] = files_by_root.get(root, 0) + 1
    records = manifest_files(manifest)
    if job:
        total_files = sum(1 for item in upload_plan if not item.get("empty_dir"))
        job.update(total_files=total_files, done_files=0, skipped_files=0, message=f"准备上传 {total_files} 个文件...")
        manual_log(config, f"任务 {job.job_id} 清单 {manifest_path}")
        manual_log(config, f"任务 {job.job_id} 发现 {total_files} 个待上传文件")
    for raw_path in raw_paths:
        if job and job.cancel_event.is_set():
            raise UploadCancelled("上传已取消")
        source = Path(raw_path).expanduser().resolve()
        result = {"path": str(source), "status": "", "message": ""}
        try:
            if job:
                job.set_row_status(str(source), "上传中...")
                job.update(message=f"正在处理：{source.name}")
                manual_log(config, f"任务 {job.job_id} 处理 {source}")
            if not source.exists():
                raise FileNotFoundError(f"本地文件不存在：{source}")
            if source.name == ".DS_Store":
                raise ValueError("跳过 .DS_Store")
            uploaded_count = upload_local_item(
                client,
                source,
                destination,
                job=job,
                root_path=str(source),
                manifest_path=manifest_path,
                manifest=manifest,
                manifest_lock=manifest_lock,
            )
            completed_by_root[str(source)] = uploaded_count
            expected_count = files_by_root.get(str(source), uploaded_count)
            if stage_after_upload:
                if job and job.cancel_event.is_set():
                    raise UploadCancelled("上传已取消")
                if uploaded_count < expected_count:
                    raise RuntimeError(f"目录还有 {expected_count - uploaded_count} 个文件未完成，暂不移入暂存区")
                staged_path = stage_manual_item(config, source, destination, uploaded_count)
                result["status"] = "staged"
                result["message"] = f"已上传并移入暂存区：{staged_path}"
                if job:
                    job.set_row_status(str(source), "已暂存")
            else:
                if uploaded_count < expected_count:
                    result["status"] = "partial"
                    result["message"] = f"部分完成：{uploaded_count}/{expected_count} 个文件成功或已跳过"
                else:
                    result["status"] = "uploaded"
                    result["message"] = f"已上传 {uploaded_count} 个文件"
                if job:
                    job.set_row_status(str(source), "部分完成" if result["status"] == "partial" else "已上传")
        except Exception as error:
            if isinstance(error, UploadCancelled):
                raise
            result["status"] = "failed"
            result["message"] = redact_error(error)
            if job:
                job.set_row_status(str(source), "失败：" + result["message"])
                manual_log(config, f"任务 {job.job_id} 失败 {source}：{result['message']}")
        results.append(result)
        if job:
            job.add_result(result)
    return results


def trash_local_items(raw_paths: list[str], trash: Callable[[Path], None] = move_to_trash) -> list[dict[str, str]]:
    results: list[dict[str, str]] = []
    protected = {Path("/").resolve(), Path.home().resolve()}
    for raw_path in raw_paths:
        source = Path(raw_path).expanduser().resolve()
        result = {"path": str(source), "status": "", "message": ""}
        try:
            if source in protected:
                raise ValueError(f"不允许将此目录放入回收站：{source}")
            if not source.exists():
                raise FileNotFoundError(f"本地文件不存在：{source}")
            trash(source)
            result["status"] = "trashed"
            result["message"] = "已放入回收站"
        except Exception as error:
            result["status"] = "failed"
            result["message"] = str(error)
        results.append(result)
    return results


def paste_local_items(raw_paths: list[str], raw_destination: str, operation: str) -> list[dict[str, str]]:
    if operation not in {"copy", "move"}:
        raise ValueError("不支持的粘贴操作")
    destination = Path(raw_destination).expanduser().resolve()
    if not destination.exists():
        raise FileNotFoundError(f"目标目录不存在：{destination}")
    if not destination.is_dir():
        raise NotADirectoryError(f"目标不是目录：{destination}")
    protected = {Path("/").resolve(), Path.home().resolve()}
    results: list[dict[str, str]] = []
    for raw_path in raw_paths:
        source = Path(raw_path).expanduser().resolve()
        target = destination / source.name
        result = {"path": str(source), "target": str(target), "status": "", "message": ""}
        try:
            if operation == "move" and source in protected:
                raise ValueError(f"不允许剪切此目录：{source}")
            if not source.exists():
                raise FileNotFoundError(f"本地文件不存在：{source}")
            if target.exists():
                raise FileExistsError(f"目标已存在同名项：{target.name}")
            if source.is_dir() and (destination == source or source in destination.parents):
                raise ValueError("不能把文件夹粘贴到它自己或它的子目录里")
            if operation == "copy":
                if source.is_dir():
                    shutil.copytree(source, target, symlinks=True)
                elif source.is_file():
                    shutil.copy2(source, target)
                else:
                    raise ValueError(f"不支持的本地项目：{source}")
                result["status"] = "copied"
                result["message"] = "已复制"
            else:
                shutil.move(str(source), str(target))
                result["status"] = "moved"
                result["message"] = "已移动"
        except Exception as error:
            result["status"] = "failed"
            result["message"] = str(error)
        results.append(result)
    return results


def create_local_item(raw_directory: object, kind: str) -> Path:
    directory = Path(str(raw_directory)).expanduser().resolve()
    if not directory.exists():
        raise FileNotFoundError(f"本地目录不存在：{directory}")
    if not directory.is_dir():
        raise NotADirectoryError(f"不是本地目录：{directory}")
    if kind == "folder":
        path = unique_local_child(directory, "新建文件夹")
        path.mkdir()
        return path
    if kind == "text":
        path = unique_local_child(directory, "新建文本.txt")
        path.write_text("", encoding="utf-8")
        return path
    raise ValueError("不支持的新建类型")


def rename_local_item(raw_path: object, raw_new_name: object) -> Path:
    source = Path(str(raw_path)).expanduser().resolve()
    if not source.exists():
        raise FileNotFoundError(f"本地文件不存在：{source}")
    new_name = validate_local_name(raw_new_name)
    target = source.with_name(new_name)
    if target == source:
        return source
    if target.exists():
        raise FileExistsError(f"目标已存在同名项：{new_name}")
    source.rename(target)
    return target


def validate_local_name(raw_name: object) -> str:
    name = str(raw_name).strip()
    if not name:
        raise ValueError("名称不能为空")
    if "/" in name or name in {".", ".."}:
        raise ValueError("名称不能包含 /")
    return name


def unique_local_child(directory: Path, name: str) -> Path:
    candidate = directory / name
    if not candidate.exists():
        return candidate
    stem = Path(name).stem
    suffix = Path(name).suffix
    counter = 2
    while True:
        candidate = directory / f"{stem} {counter}{suffix}"
        if not candidate.exists():
            return candidate
        counter += 1


def download_netdisk_items(config: Config, remote_paths: list[str], raw_destination: str, delete_after_download: bool) -> list[dict[str, str]]:
    destination = Path(raw_destination).expanduser().resolve()
    if not destination.exists():
        raise FileNotFoundError(f"本地目标目录不存在：{destination}")
    if not destination.is_dir():
        raise NotADirectoryError(f"本地目标不是目录：{destination}")
    client = McpBaiduClient(config)
    results: list[dict[str, str]] = []
    downloaded_roots: list[str] = []
    for remote_path in remote_paths:
        normalized = normalize_remote_item_path(remote_path)
        result = {"path": normalized, "target": str(destination / PurePosixPath(normalized).name), "status": "", "message": ""}
        try:
            downloaded_count = download_netdisk_item(client, normalized, destination)
            result["status"] = "downloaded"
            result["message"] = f"已下载 {downloaded_count} 个文件"
            downloaded_roots.append(normalized)
        except Exception as error:
            result["status"] = "failed"
            result["message"] = redact_error(error)
        results.append(result)
    if delete_after_download and downloaded_roots:
        try:
            client.delete_items(downloaded_roots)
            for result in results:
                if result["path"] in downloaded_roots:
                    result["status"] = "moved"
                    result["message"] += "，并已删除网盘原文件"
        except Exception as error:
            message = "下载成功，但删除网盘原文件失败：" + redact_error(error)
            for result in results:
                if result["path"] in downloaded_roots:
                    result["status"] = "failed"
                    result["message"] = message
    return results


def download_netdisk_item(client: McpBaiduClient, remote_path: str, local_dir: Path) -> int:
    entry = client.find_item(remote_path)
    name = PurePosixPath(remote_path).name
    target = local_dir / name
    if int(entry.get("isdir", 0)):
        if target.exists():
            raise FileExistsError(f"本地已存在同名项：{target.name}")
        target.mkdir(parents=True)
        count = 0
        children = client.list_directory(remote_path, limit=1000).get("entries", [])
        for child in children:
            count += download_netdisk_item(client, str(child["path"]), target)
        return count
    client.download_file(remote_path, target)
    return 1


def upload_local_item(
    client: McpBaiduClient,
    source: Path,
    destination: str,
    job: UploadJob | None = None,
    root_path: str = "",
    manifest_path: Path | None = None,
    manifest: dict[str, object] | None = None,
    manifest_lock: threading.Lock | None = None,
) -> int:
    if manifest_path and manifest is not None and manifest_lock is None:
        manifest_lock = threading.Lock()
    destination = normalize_destination(destination)
    if source.is_file():
        remote_path = join_remote_path(destination, source.name)
        return upload_one_file(client, source, remote_path, job, root_path or str(source), manifest_path, manifest, manifest_lock)
    if not source.is_dir():
        raise ValueError(f"不是普通文件或目录：{source}")
    files = [path for path in source.rglob("*") if path.is_file() and path.name != ".DS_Store"]
    if not files:
        client.create_directory(join_remote_path(destination, source.name))
        return 0
    completed = 0
    max_workers = min(UPLOAD_CONCURRENCY, len(files))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []
        for file_path in files:
            remote_relative = PurePosixPath(source.name) / file_path.relative_to(source).as_posix()
            futures.append(
                executor.submit(
                    upload_one_file,
                    client,
                    file_path,
                    join_remote_path(destination, remote_relative.as_posix()),
                    job,
                    root_path or str(source),
                    manifest_path,
                    manifest,
                    manifest_lock,
                )
            )
        for future in as_completed(futures):
            if job and job.cancel_event.is_set():
                for item in futures:
                    item.cancel()
                raise UploadCancelled("上传已取消")
            try:
                completed += future.result()
            except UploadCancelled:
                for item in futures:
                    item.cancel()
                raise
            except Exception:
                continue
    return completed


def upload_one_file(
    client: McpBaiduClient,
    source: Path,
    remote_path: str,
    job: UploadJob | None,
    root_path: str,
    manifest_path: Path | None,
    manifest: dict[str, object] | None,
    manifest_lock: threading.Lock | None = None,
) -> int:
    if job and job.cancel_event.is_set():
        raise UploadCancelled("上传已取消")
    source_size = source.stat().st_size
    record = manifest_record_safe(manifest_lock, manifest, source)
    if job:
        next_index = job.file_started(root_path, source)
        manual_log(job.config, f"任务 {job.job_id} 上传 {next_index}/{job.total_files}: {source} -> {remote_path}")
    if record.get("status") in {"uploaded", "skipped"} and int(record.get("size", -1) or -1) == source_size:
        try:
            if client.remote_file_matches(remote_path, source_size, source):
                if manifest_path and manifest is not None:
                    update_manifest_file_safe(
                        manifest_lock,
                        manifest_path,
                        manifest,
                        source,
                        remote_path=remote_path,
                        size=source_size,
                        status="skipped",
                        message="清单已完成，远端大小、MD5 一致，跳过",
                    )
                if job:
                    job.file_done(root_path, source, skipped=True)
                    manual_log(job.config, f"任务 {job.job_id} 跳过 {source} -> {remote_path}")
                return 1
        except Exception as error:
            if job:
                manual_log(job.config, f"任务 {job.job_id} 清单跳过校验失败，重新上传 {source}：{redact_error(error)}")
    try:
        if client.remote_file_matches(remote_path, source_size, source):
            if manifest_path and manifest is not None:
                update_manifest_file_safe(
                    manifest_lock,
                    manifest_path,
                    manifest,
                    source,
                    remote_path=remote_path,
                    size=source_size,
                    status="skipped",
                    message="远端已存在且大小、MD5 一致，跳过",
                )
            if job:
                job.file_done(root_path, source, skipped=True)
                manual_log(job.config, f"任务 {job.job_id} 远端已存在，跳过 {source} -> {remote_path}")
            return 1
    except FileNotFoundError:
        pass

    def on_verifying() -> None:
        if job:
            job.file_verifying(root_path, source)
            manual_log(job.config, f"任务 {job.job_id} 校验 {source} -> {remote_path}")

    try:
        verification = client.upload_file(source, remote_path, on_verifying=on_verifying)
    except Exception as error:
        if manifest_path and manifest is not None:
            update_manifest_file_safe(
                manifest_lock,
                manifest_path,
                manifest,
                source,
                remote_path=remote_path,
                size=source_size,
                status="failed",
                message=redact_error(error),
            )
        if job:
            job.file_failed(root_path, source, {"path": str(source), "remote_path": remote_path, "message": redact_error(error)})
            manual_log(job.config, f"任务 {job.job_id} 文件失败 {source} -> {remote_path}：{redact_error(error)}")
        raise
    if manifest_path and manifest is not None:
        update_manifest_file_safe(
            manifest_lock,
            manifest_path,
            manifest,
            source,
            remote_path=remote_path,
            size=source_size,
            status="uploaded",
            message=getattr(verification, "summary", "上传完成"),
        )
    if job:
        job.file_done(root_path, source)
    return 1


def count_uploadable_files(source: Path) -> int:
    if not source.exists() or source.name == ".DS_Store":
        return 0
    if source.is_file():
        return 1
    if source.is_dir():
        return sum(1 for path in source.rglob("*") if path.is_file() and path.name != ".DS_Store")
    return 0


def stage_manual_item(config: Config, source: Path, destination: str, uploaded_count: int) -> Path:
    fingerprint = Fingerprint.from_path(source)
    relative_key = local_history_key(source)
    remote_target = join_remote_path(destination, source.name)
    store = HistoryStore(config.database_path, config.state_path)
    try:
        store.mark_status(relative_key, fingerprint, "uploading", remote_target)
        store.mark_verified(relative_key, fingerprint, remote_target, ManualVerification(uploaded_count))
        staged_path = unique_staging_path(config.staging_dir / relative_key)
        staged_path.parent.mkdir(parents=True, exist_ok=True)
        staged_path = Path(shutil.move(str(source), str(staged_path)))
        cleanup_at = (datetime.now(timezone.utc) + timedelta(days=config.retention_days)).strftime("%Y-%m-%d %H:%M:%S")
        store.mark_staged(relative_key, fingerprint, staged_path, cleanup_at)
        return staged_path
    finally:
        store.close()


class ManualVerification:
    def __init__(self, uploaded_count: int):
        self.summary = f"手动上传成功；已上传 {uploaded_count} 个文件"
        self.local_md5 = ""
        self.remote_md5 = ""
        self.fs_id = ""


def local_history_key(source: Path) -> Path:
    return Path("local") / Path(*source.parts[1:])


def unique_staging_path(path: Path) -> Path:
    if not path.exists():
        return path
    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    candidate = path.with_name(f"{path.name}.{timestamp}")
    counter = 1
    while candidate.exists():
        candidate = path.with_name(f"{path.name}.{timestamp}.{counter}")
        counter += 1
    return candidate


def normalize_destination(destination: object) -> str:
    path = "/" + str(destination).strip().strip("/")
    return "/" if path == "/" else path


def join_remote_path(base: object, name: object) -> str:
    base_path = normalize_destination(base)
    clean_name = str(name).strip().strip("/")
    if not clean_name:
        return base_path
    return f"/{clean_name}" if base_path == "/" else f"{base_path}/{clean_name}"


def redact_error(error: Exception) -> str:
    return str(error).replace("access_token=", "access_token=[REDACTED]")


DASHBOARD_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>cloud-disk 上传状态</title>
  <style>
    :root { color-scheme: light; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
    body { margin: 0; color: #17212b; background: #f5f7f9; }
    header { padding: 22px 28px 18px; background: #fff; border-bottom: 1px solid #dde3e8; }
    h1 { margin: 0 0 5px; font-size: 22px; letter-spacing: 0; }
    p { margin: 0; color: #66727e; font-size: 13px; }
    main { padding: 18px 28px 28px; }
    .summary { display: grid; grid-template-columns: repeat(7, minmax(105px, 1fr)); gap: 10px; margin-bottom: 16px; }
    .stat { background: #fff; border: 1px solid #dde3e8; border-radius: 6px; padding: 12px 14px; }
    .stat span { color: #697683; font-size: 12px; }
    .stat strong { display: block; margin-top: 4px; font-size: 22px; }
    .toolbar { display: flex; align-items: center; gap: 8px; margin-bottom: 12px; flex-wrap: wrap; }
    button, select { height: 34px; border: 1px solid #c8d1d9; background: #fff; border-radius: 5px; padding: 0 11px; color: #24313d; }
    button:hover { background: #eef4f7; cursor: pointer; }
    .primary { color: #fff; border-color: #167a72; background: #167a72; }
    .primary:hover { background: #11665f; }
    .spacer { flex: 1; }
    table { width: 100%; border-collapse: collapse; background: #fff; border: 1px solid #dde3e8; font-size: 13px; }
    th, td { padding: 10px 11px; border-bottom: 1px solid #e7ecef; text-align: left; vertical-align: top; }
    th { color: #5b6874; background: #f9fbfc; font-size: 12px; }
    .path { max-width: 270px; overflow-wrap: anywhere; }
    .verify { max-width: 330px; color: #53606b; }
    .error { color: #b1372d; max-width: 330px; overflow-wrap: anywhere; }
    .status { white-space: nowrap; font-weight: 600; }
    .verified, .staged { color: #13766e; } .failed { color: #b1372d; } .uploading, .verifying { color: #976300; }
    .muted { color: #78848e; }
    @media (max-width: 900px) {
      main, header { padding-left: 14px; padding-right: 14px; }
      .summary { grid-template-columns: repeat(2, minmax(100px, 1fr)); }
      .wide { display: none; }
    }
  </style>
</head>
<body>
  <header><h1>cloud-disk 上传状态</h1><p id="subtitle">本地归档投递箱 · 正在连接</p></header>
  <main>
    <section class="summary">
      <div class="stat"><span>等待处理</span><strong id="waiting">-</strong></div>
      <div class="stat"><span>上传或校验中</span><strong id="uploading">-</strong></div>
      <div class="stat"><span>校验成功</span><strong id="verified">-</strong></div>
      <div class="stat"><span>暂存中</span><strong id="staged">-</strong></div>
      <div class="stat"><span>已入废纸篓</span><strong id="trashed">-</strong></div>
      <div class="stat"><span>失败</span><strong id="failed">-</strong></div>
      <div class="stat"><span>最近成功</span><strong id="latest" style="font-size:14px">-</strong></div>
    </section>
    <div class="toolbar">
      <select id="filter" title="筛选状态">
        <option value="all">全部状态</option>
        <option value="waiting_stable">等待文件稳定</option>
        <option value="uploading">上传中</option>
        <option value="verifying">远端校验中</option>
        <option value="verified">校验成功</option>
        <option value="staged">暂存中</option>
        <option value="trashed">已入废纸篓</option>
        <option value="failed">失败</option>
      </select>
      <button id="pause">暂停监听</button>
      <button id="openInbox">打开投递目录</button>
      <span class="spacer"></span>
      <button id="refresh">刷新</button>
    </div>
    <table>
      <thead><tr><th>文件</th><th class="wide">网盘路径</th><th>大小</th><th>状态</th><th class="wide">校验结果或错误</th><th class="wide">暂存路径</th><th>剩余时间</th><th>开始时间</th><th>结束时间</th><th>耗时</th><th></th></tr></thead>
      <tbody id="rows"></tbody>
    </table>
  </main>
  <script>
    const labels = {waiting_stable:"等待文件稳定", waiting_retry:"等待重试", uploading:"上传中", verifying:"远端校验中", verified:"校验成功", staged:"暂存中", trashed:"已入废纸篓", legacy_verified:"历史成功", failed:"失败"};
    const size = n => n < 1024 ? n+" B" : n < 1048576 ? (n/1024).toFixed(1)+" KB" : n < 1073741824 ? (n/1048576).toFixed(1)+" MB" : (n/1073741824).toFixed(2)+" GB";
    const time = s => s ? new Date(s.replace(" ","T")+"Z").toLocaleString("zh-CN",{hour12:false,timeZone:"Asia/Shanghai"}) : "-";
    const duration = s => s == null ? "-" : s < 60 ? s.toFixed(1)+" 秒" : (s/60).toFixed(1)+" 分钟";
    const remaining = s => {
      if (!s) return "-";
      const seconds=(new Date(s.replace(" ","T")+"Z")-new Date())/1000;
      if (seconds <= 0) return "待清理";
      if (seconds < 86400) return Math.ceil(seconds/3600)+" 小时";
      return Math.ceil(seconds/86400)+" 天";
    };
    const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
    async function refresh() {
      const data = await fetch("/api/status?status="+document.querySelector("#filter").value).then(r=>r.json());
      const s=data.summary;
      for (const key of ["waiting","uploading","verified","staged","trashed","failed"]) document.querySelector("#"+key).textContent=s[key];
      document.querySelector("#latest").textContent=time(s.latest_verified_at);
      document.querySelector("#subtitle").textContent=s.paused ? "监听已暂停" : "监听运行中 · 远端目录 /tmp";
      document.querySelector("#pause").textContent=s.paused ? "继续监听" : "暂停监听";
      document.querySelector("#pause").dataset.paused=s.paused;
      document.querySelector("#rows").innerHTML=data.uploads.map(u=>{
        const detail=u.error ? `<span class="error">${esc(u.error)}</span>` : `<span class="verify">${esc(u.verification || "-")}</span>`;
        const retry=u.status==="failed"||u.status==="waiting_retry" ? `<button onclick="retry(${u.id})">重试</button>` : "";
        return `<tr><td class="path">${esc(u.relative_path)}</td><td class="path wide">${esc(u.remote_path||"-")}</td><td>${size(u.size)}</td><td class="status ${esc(u.status)}">${esc(labels[u.status]||u.status)}</td><td class="wide">${detail}</td><td class="path wide">${esc(u.staged_path||"-")}</td><td>${remaining(u.cleanup_at)}</td><td class="muted">${esc(time(u.started_at))}</td><td class="muted">${esc(time(u.finished_at))}</td><td>${duration(u.duration_seconds)}</td><td>${retry}<button onclick="removeRow(${u.id})">删除</button></td></tr>`;
      }).join("") || `<tr><td colspan="11" class="muted">暂无记录</td></tr>`;
    }
    async function post(url, body={}) { await fetch(url,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)}); await refresh(); }
    async function retry(id) { await post("/api/retry/"+id); }
    async function removeRow(id) { if (confirm("只删除这条状态记录，不会删除本地文件或网盘文件。确认删除？")) await post("/api/delete/"+id); }
    document.querySelector("#filter").onchange=refresh;
    document.querySelector("#refresh").onclick=refresh;
    document.querySelector("#pause").onclick=()=>post("/api/pause",{paused:document.querySelector("#pause").dataset.paused!=="true"});
    document.querySelector("#openInbox").onclick=()=>post("/api/open-inbox");
    refresh(); setInterval(refresh,3000);
  </script>
</body></html>"""


ORGANIZER_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>cloud-disk 网盘整理</title>
  <style>
    :root { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; color: #17212b; }
    html, body { height: 100%; }
    body { margin: 0; background: #f4f6f8; overflow: hidden; }
    header { padding: 18px 24px; background: #fff; border-bottom: 1px solid #dce3e8; display:flex; align-items:center; gap:14px; }
    h1 { margin: 0; font-size: 21px; }
    a { color: #12665f; text-decoration: none; }
    .hidden-toggle { margin-left: auto; display: inline-flex; align-items: center; gap: 6px; font-size: 13px; color: #57636d; cursor: pointer; user-select: none; }
    .hidden-toggle input { cursor: pointer; margin: 0; }
    main { height: calc(100vh - 59px); padding: 16px 20px 24px; box-sizing: border-box; }
    .panes { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; height: 100%; min-height: 0; }
    .pane { background: #fff; border: 1px solid #dce3e8; border-radius: 6px; display: flex; flex-direction: column; min-width: 0; min-height: 0; overscroll-behavior-x: contain; }
    .pane.active { border-color: #167a72; box-shadow: 0 0 0 2px rgba(22,122,114,.14); }
    .bar { padding: 10px; border-bottom: 1px solid #e6ebef; display: grid; grid-template-columns: 1fr auto auto auto; gap: 8px; align-items: center; }
    .bar.modebar { grid-template-columns: auto 1fr auto auto auto; }
    input { height: 32px; border: 1px solid #c9d2da; border-radius: 5px; padding: 0 9px; min-width: 0; }
    input[type="checkbox"] { height: auto; min-width: auto; }
    button { height: 32px; border: 1px solid #c9d2da; background: #fff; border-radius: 5px; padding: 0 10px; color: #23313d; }
    button:hover { background: #edf3f6; cursor: pointer; }
    .primary { background: #167a72; color: #fff; border-color: #167a72; }
    .primary:hover { background: #12685f; }
    .danger { color: #a6322b; border-color: #d8aaa6; }
    .danger:hover { color: #8b241e; background: #faeceb; }
    .mode-switch { display: inline-flex; border: 1px solid #c9d2da; border-radius: 5px; overflow: hidden; height: 32px; }
    .mode-switch button { border: 0; border-radius: 0; height: 32px; padding: 0 10px; }
    .mode-switch button.active { background: #167a72; color: #fff; }
    .pathline { padding: 8px 10px; font-size: 13px; color: #65727d; border-bottom: 1px solid #e6ebef; display: flex; justify-content: space-between; gap: 12px; align-items: center; min-width: 0; }
    .breadcrumb { min-width: 0; display: flex; align-items: center; gap: 4px; flex-wrap: wrap; overflow-wrap: anywhere; }
    .breadcrumb-label, .breadcrumb-separator { color: #65727d; }
    .breadcrumb button { height: auto; border: 0; background: transparent; padding: 0 1px; color: #65727d; font: inherit; font-weight: 700; }
    .breadcrumb button:hover { background: transparent; color: #12665f; text-decoration: underline; }
    .entry-count { flex: 0 0 auto; color: #78848e; font-weight: 700; }
    .list { overflow: auto; flex: 1; min-height: 0; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { padding: 8px 9px; border-bottom: 1px solid #edf1f3; text-align: left; }
    th { position: sticky; top: 0; background: #f9fbfc; color: #5c6974; z-index: 1; }
    .sort-button { border: 0; background: transparent; color: inherit; font: inherit; font-weight: 700; height: auto; padding: 0; }
    .sort-button:hover { background: transparent; color: #12665f; text-decoration: underline; }
    .load-more-row td { text-align: center; background: #fbfcfd; }
    .load-more-row button { height: 28px; font-size: 12px; }
    tbody tr { cursor: pointer; }
    tbody tr:hover { background: #f4f8f8; }
    tr.selected { background: #e7f2ef; }
    tr.selected:hover { background: #dfeeea; }
    .name { overflow-wrap: anywhere; }
    .rename-input { width: min(420px, 96%); height: 26px; font: inherit; font-weight: inherit; color: inherit; }
    .dir { font-weight: 700; color: #12665f; }
    .muted { color: #78848e; }
    .footer { padding: 9px 10px; border-top: 1px solid #e6ebef; display: grid; gap: 8px; align-items: stretch; }
    .footer-actions { display: grid; gap: 8px; min-width: 0; }
    .action-row { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; min-width: 0; }
    .action-row.cross { padding-bottom: 8px; border-bottom: 1px solid #e4eaee; }
    .action-row.cross button { height: 29px; font-size: 12px; }
    .action-row.local button { height: 29px; font-size: 12px; background: #f8fafb; }
    .action-row.local button:hover { background: #edf3f6; }
    .action-row.local button.danger { background: #fff; }
    .error { color: #b1372d; }
    .row-status { color: #65727d; }
    .row-status.ok { color: #167a72; font-weight: 700; }
    .row-status.error { color: #b1372d; font-weight: 700; }
    .upload-panel { position: fixed; right: 18px; bottom: 18px; width: min(440px, calc(100vw - 36px)); max-height: 44vh; overflow: auto; z-index: 15; display: none; background: rgba(255,255,255,.96); border: 1px solid #cfd8df; border-radius: 7px; box-shadow: 0 12px 34px rgba(0,0,0,.18); }
    .upload-panel.open { display: block; }
    .upload-panel-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; padding: 10px 12px 8px; border-bottom: 1px solid #e6ebef; }
    .upload-panel-title { font-weight: 700; color: #17212b; }
    .upload-panel-body { padding: 10px 12px; display: grid; gap: 8px; font-size: 12px; color: #5c6974; }
    .progress-track { height: 7px; border-radius: 99px; background: #e6eef1; overflow: hidden; }
    .progress-fill { height: 100%; background: #167a72; width: 0%; }
    .upload-stats { display: flex; flex-wrap: wrap; gap: 8px 12px; }
    .upload-current { overflow-wrap: anywhere; color: #23313d; }
    .upload-failures { margin: 0; padding-left: 16px; color: #a6322b; max-height: 92px; overflow: auto; }
    .preview-overlay { position: fixed; inset: 0; background: rgba(16, 27, 37, .54); display: none; align-items: center; justify-content: center; z-index: 10; padding: 24px; box-sizing: border-box; }
    .preview-overlay.open { display: flex; }
    .preview-dialog { background: #fff; border-radius: 8px; width: min(1120px, 96vw); height: min(820px, 92vh); display: flex; flex-direction: column; overflow: hidden; box-shadow: 0 18px 60px rgba(0,0,0,.24); }
    .preview-head { padding: 10px 12px; border-bottom: 1px solid #e1e7eb; display: flex; align-items: center; gap: 10px; }
    .preview-title { flex: 1; font-weight: 700; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .preview-body { flex: 1; min-height: 0; overflow: auto; background: #f8fafb; display: flex; align-items: center; justify-content: center; }
    .preview-body img { max-width: 100%; max-height: 100%; object-fit: contain; }
    .preview-body iframe, .preview-body video { width: 100%; height: 100%; border: 0; background: #fff; }
    .preview-body audio { width: min(760px, 86vw); }
    .preview-text { box-sizing: border-box; width: 100%; height: 100%; margin: 0; padding: 16px; white-space: pre-wrap; overflow: auto; background: #fff; color: #17212b; font: 13px/1.5 ui-monospace, SFMono-Regular, Menlo, monospace; }
    .preview-message { max-width: 560px; padding: 22px; color: #5c6974; text-align: center; }
    .context-menu { position: fixed; display: none; z-index: 20; min-width: 188px; padding: 5px; background: #fff; border: 1px solid #cfd8df; border-radius: 7px; box-shadow: 0 12px 32px rgba(0,0,0,.18); }
    .context-menu.open { display: block; }
    .context-menu button { display: block; width: 100%; height: 30px; border: 0; border-radius: 4px; text-align: left; background: transparent; }
    .context-menu button:hover { background: #edf3f6; }
    .context-menu .danger-item { color: #a6322b; }
    .context-menu hr { border: 0; border-top: 1px solid #e6ebef; margin: 5px 0; }
    @media (max-width: 950px) {
      body { overflow: auto; }
      main { height: auto; min-height: calc(100vh - 59px); }
      .panes { grid-template-columns: 1fr; height: auto; }
      .pane { height: calc(100vh - 96px); min-height: 360px; }
    }
  </style>
</head>
<body>
  <header>
    <h1>网盘整理</h1>
    <a href="/">上传状态</a>
    <span class="muted">网盘整理与本地传输</span>
    <label class="hidden-toggle" title="显示本地以 . 开头的隐藏文件/文件夹">
      <input type="checkbox" id="showHiddenLocal" onchange="toggleHiddenLocal(this.checked)">
      显示隐藏文件
    </label>
  </header>
  <main>
    <section class="panes">
      <div class="pane" id="left"></div>
      <div class="pane" id="right"></div>
    </section>
  </main>
  <div class="preview-overlay" id="previewOverlay" onclick="if(event.target===this) closePreview()">
    <div class="preview-dialog">
      <div class="preview-head">
        <div class="preview-title" id="previewTitle">预览</div>
        <button onclick="closePreview()">关闭</button>
      </div>
      <div class="preview-body" id="previewBody"></div>
    </div>
  </div>
  <div class="context-menu" id="contextMenu"></div>
  <div class="upload-panel" id="uploadPanel"></div>
  <script>
    const isDesktopApp = new URLSearchParams(window.location.search).get("desktop") === "1";
    const NETDISK_PAGE_SIZE = 100;
    const state = {
      activeSide: "left",
      showHiddenLocal: localStorage.getItem("showHiddenLocal") === "1",
      left: { mode: "local", path: "~/0.common", loadedPath: "", entries: [], selected: new Set(), message: "", statuses: {}, sortKey: "name", sortDirection: "asc", lastSwipeAt: 0, cursorPath: "", anchorPath: "", loadSeq: 0, editingPath: "", renaming: false, loading: false, loadingMore: false, hasMore: false, nextStart: 0, loadError: "" },
      right: { mode: "local", path: "~/0.common", loadedPath: "", entries: [], selected: new Set(), message: "", statuses: {}, sortKey: "name", sortDirection: "asc", lastSwipeAt: 0, cursorPath: "", anchorPath: "", loadSeq: 0, editingPath: "", renaming: false, loading: false, loadingMore: false, hasMore: false, nextStart: 0, loadError: "" },
      previewPath: "",
      uploadJobId: "",
      uploadJobSourceSide: "",
      uploadJobTargetSide: "",
      uploadTimer: null,
      uploadJobSnapshot: null,
      uploadPanelClosed: false,
      localClipboard: {operation: "", paths: [], sourceSide: ""},
    };
    const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
    const size = n => n < 1024 ? n+" B" : n < 1048576 ? (n/1024).toFixed(1)+" KB" : n < 1073741824 ? (n/1048576).toFixed(1)+" MB" : (n/1073741824).toFixed(2)+" GB";
    const time = n => n ? new Date(n*1000).toLocaleString("zh-CN",{hour12:false,timeZone:"Asia/Shanghai"}) : "-";
    const parent = p => p === "/" ? "/" : "/" + p.split("/").filter(Boolean).slice(0,-1).join("/");
    const join = (p, name) => (p === "/" ? "" : p) + "/" + name;
    const basename = p => String(p).split("/").filter(Boolean).pop() || "/";
    const sortMark = (side, key) => state[side].sortKey === key ? (state[side].sortDirection === "asc" ? " ↑" : " ↓") : "";
    const otherSide = side => side === "left" ? "right" : "left";
    const isLocalPane = side => state[side].mode === "local";

    function transferButtonHtml(side) {
      const other = otherSide(side);
      const pane = state[side];
      const target = state[other];
      const otherLabel = other === "left" ? "左侧" : "右侧";
      if (pane.mode === "local" && target.mode === "netdisk") {
        return `<button class="primary" onclick="transferSelected('${side}', '${other}', 'copy')">上传</button><button onclick="transferSelected('${side}', '${other}', 'move')">上传并删除</button>`;
      }
      if (pane.mode === "netdisk" && target.mode === "local") {
        return `<button class="primary" onclick="transferSelected('${side}', '${other}', 'copy')">下载</button>`;
      }
      return `<button class="primary" onclick="transferSelected('${side}', '${other}', 'copy')">复制到${otherLabel}</button><button onclick="transferSelected('${side}', '${other}', 'move')">移动到${otherLabel}</button>`;
    }

    function addTransferMenuItems(items, side) {
      const other = otherSide(side);
      const pane = state[side];
      const target = state[other];
      const otherLabel = other === "left" ? "左侧" : "右侧";
      const add = (label, action) => items.push(`<button onclick="${action}; closeContextMenu()">${label}</button>`);
      if (pane.mode === "local" && target.mode === "netdisk") {
        add("上传", `transferSelected('${side}', '${other}', 'copy')`);
        add("上传并删除", `transferSelected('${side}', '${other}', 'move')`);
        return;
      }
      if (pane.mode === "netdisk" && target.mode === "local") {
        add("下载", `transferSelected('${side}', '${other}', 'copy')`);
        return;
      }
      add(`复制到${otherLabel}`, `transferSelected('${side}', '${other}', 'copy')`);
      add(`移动到${otherLabel}`, `transferSelected('${side}', '${other}', 'move')`);
    }

    function breadcrumbHtml(side) {
      const rawPath = String(state[side].path || "/");
      const parts = rawPath.split("/").filter(Boolean);
      const crumbs = [`<span class="breadcrumb-label">当前目录：</span>`];
      if (rawPath.startsWith("/")) {
        crumbs.push(`<button data-action="path-jump" data-path="/">/</button>`);
      }
      let current = rawPath.startsWith("/") ? "" : "";
      parts.forEach((part, index) => {
        current = rawPath.startsWith("/")
          ? "/" + parts.slice(0, index + 1).join("/")
          : parts.slice(0, index + 1).join("/");
        if (index > 0) crumbs.push(`<span class="breadcrumb-separator">/</span>`);
        crumbs.push(`<button data-action="path-jump" data-path="${esc(current)}">${esc(part)}</button>`);
      });
      if (!parts.length && !rawPath.startsWith("/")) {
        crumbs.push(`<button data-action="path-jump" data-path="${esc(rawPath)}">${esc(rawPath)}</button>`);
      }
      return `<div class="breadcrumb">${crumbs.join("")}</div>`;
    }

    function sortedEntries(side) {
      const pane = state[side];
      const direction = pane.sortDirection === "asc" ? 1 : -1;
      return [...pane.entries].sort((a, b) => {
        if (a.isdir !== b.isdir) return a.isdir ? -1 : 1;
        if (pane.sortKey === "size") return direction * (a.size - b.size);
        if (pane.sortKey === "server_mtime") return direction * (a.server_mtime - b.server_mtime);
        return direction * a.name.localeCompare(b.name, "zh-CN", {numeric: true, sensitivity: "base"});
      });
    }

    function entryCountHtml(side) {
      const pane = state[side];
      if (pane.loading && !pane.entries.length) return "加载中";
      return `${pane.entries.length}${pane.hasMore ? "+" : ""} 项`;
    }

    function tableBodyHtml(side, colspan) {
      const pane = state[side];
      if (pane.loading && !pane.entries.length) return `<tr><td colspan="${colspan}" class="muted">加载中...</td></tr>`;
      if (pane.loadError && !pane.entries.length) {
        return `<tr><td colspan="${colspan}" class="error">${esc(pane.loadError)} <button onclick="loadPane('${side}', true)">刷新</button></td></tr>`;
      }
      const rows = sortedEntries(side).map(e => rowHtml(side, e));
      if (!rows.length) rows.push(`<tr><td colspan="${colspan}" class="muted">空目录</td></tr>`);
      if (pane.hasMore) {
        rows.push(`<tr class="load-more-row"><td colspan="${colspan}"><button ${pane.loadingMore ? "disabled" : ""} onclick="loadMore('${side}')">${pane.loadingMore ? "加载中..." : "加载更多"}</button></td></tr>`);
      }
      return rows.join("");
    }

    function renderPane(side, resetScroll = false) {
      const other = otherSide(side);
      const pane = state[side];
      document.querySelector("#"+side).classList.toggle("active", state.activeSide === side);
      const existingList = document.querySelector(`#${side} .list`);
      const scrollTop = resetScroll ? 0 : (existingList ? existingList.scrollTop : 0);
      const isLocal = isLocalPane(side);
      const canPaste = isLocal && state.localClipboard.paths.length;
      const modeControl = `<div class="mode-switch"><button class="${pane.mode === "netdisk" ? "active" : ""}" onclick="switchMode('${side}', 'netdisk')">网盘</button><button class="${pane.mode === "local" ? "active" : ""}" onclick="switchMode('${side}', 'local')">本地</button></div>`;
      const cancelButton = state.uploadJobId && state.uploadJobSourceSide === side ? `<button class="danger" onclick="cancelUpload()">取消上传</button>` : "";
      const crossButtons = transferButtonHtml(side);
      const localButtons = isLocal
        ? `<button onclick="createLocalItem('${side}', 'folder')">新建文件夹</button><button onclick="createLocalItem('${side}', 'text')">新建txt文件</button><button onclick="startRename('${side}')">重命名</button><button onclick="setActiveSide('${side}'); setLocalClipboard('move')">剪切</button><button onclick="setActiveSide('${side}'); setLocalClipboard('copy')">复制</button><button ${canPaste ? "" : "disabled"} onclick="setActiveSide('${side}'); pasteLocalClipboard()">粘贴</button>${cancelButton}<button class="danger" onclick="setActiveSide('${side}'); trashSelected()">放入回收站</button>`
        : `<button onclick="mkdir('${side}')">新建文件夹</button><button onclick="renameSelected('${side}')">重命名</button><button class="danger" onclick="deleteSelected('${side}')">删除</button>`;
      const colspan = isLocal ? 4 : 4;
      document.querySelector("#"+side).innerHTML = `
        <div class="bar modebar">
          ${modeControl}
          <input id="${side}-path" value="${esc(pane.path)}" onkeydown="if(event.key==='Enter') go('${side}', this.value)">
          <button onclick="go('${side}', document.querySelector('#${side}-path').value)">转到</button>
          <button onclick="go('${side}', parent(state.${side}.path))">上级</button>
          <button onclick="loadPane('${side}')">刷新</button>
        </div>
        <div class="pathline">${breadcrumbHtml(side)}<span class="entry-count">${entryCountHtml(side)}</span></div>
        <div class="list">
          <table>
            <thead><tr>${isLocal ? "" : '<th style="width:34px"></th>'}<th><button class="sort-button" onclick="sortPane('${side}', 'name')">名称${sortMark(side, "name")}</button></th><th><button class="sort-button" onclick="sortPane('${side}', 'size')">大小${sortMark(side, "size")}</button></th><th><button class="sort-button" onclick="sortPane('${side}', 'server_mtime')">修改时间${sortMark(side, "server_mtime")}</button></th>${isLocal ? "<th>状态</th>" : ""}</tr></thead>
            <tbody>${tableBodyHtml(side, colspan)}</tbody>
          </table>
        </div>
        <div class="footer">
          <div class="footer-actions">
            <div class="action-row cross">${crossButtons}</div>
            <div class="action-row local">${localButtons}</div>
          </div>
        </div>`;
      bindPane(side);
      bindSwipe(side);
      bindRenameEditor(side);
      const renderedList = document.querySelector(`#${side} .list`);
      if (renderedList) renderedList.scrollTop = scrollTop;
    }

    function rowHtml(side, entry) {
      const pane = state[side];
      const isLocal = isLocalPane(side);
      const checked = state[side].selected.has(entry.path);
      const status = pane.statuses[entry.path] || "";
      const statusClass = status.startsWith("失败") || status.startsWith("错误") ? "error" : status ? "ok" : "";
      const nameCell = pane.editingPath === entry.path
        ? `<input class="rename-input" data-rename-path="${esc(entry.path)}" value="${esc(entry.name)}">`
        : esc(entry.name);
      return `<tr class="${checked ? "selected" : ""}" data-action="row-select" data-path="${esc(entry.path)}" data-isdir="${entry.isdir ? "1" : "0"}">
        ${isLocal ? "" : `<td><input type="checkbox" ${checked ? "checked" : ""} data-action="checkbox-toggle" data-path="${esc(entry.path)}"></td>`}
        <td class="name ${entry.isdir ? "dir" : ""}">${nameCell}</td>
        <td>${entry.isdir ? "-" : size(entry.size)}</td>
        <td class="muted">${time(entry.server_mtime)}</td>
        ${isLocal ? `<td class="row-status ${statusClass}">${esc(status || "-")}</td>` : ""}
      </tr>`;
    }

    function bindPane(side) {
      const root = document.querySelector("#"+side);
      root.onmousedown = () => setActiveSide(side);
      root.oncontextmenu = event => {
        if (!event.target.closest("tr[data-path]")) {
          event.preventDefault();
          setActiveSide(side);
          showContextMenu(side, event.clientX, event.clientY);
        }
      };
      document.querySelectorAll(`#${side} [data-action]`).forEach(el => {
        el.addEventListener("click", event => {
          const action = event.currentTarget.dataset.action;
          const path = event.currentTarget.dataset.path;
          setActiveSide(side);
          if (action === "checkbox-toggle") {
            event.stopPropagation();
            toggleSelection(side, path);
            return;
          }
          if (action === "path-jump") {
            event.stopPropagation();
            go(side, path);
            return;
          }
          if (action === "row-select") {
            if (event.detail >= 2) {
              event.preventDefault();
              openEntry(side, path);
              return;
            }
            selectFromPointer(side, path, event);
          }
        });
        el.addEventListener("dblclick", event => {
          const action = event.currentTarget.dataset.action;
          const path = event.currentTarget.dataset.path;
          if (action === "row-select") {
            event.preventDefault();
            openEntry(side, path);
          }
        });
        el.addEventListener("contextmenu", event => {
          const action = event.currentTarget.dataset.action;
          const path = event.currentTarget.dataset.path;
          if (action === "row-select" || action === "checkbox-toggle") {
            event.preventDefault();
            event.stopPropagation();
            setActiveSide(side);
            if (!state[side].selected.has(path)) selectSingle(side, path);
            showContextMenu(side, event.clientX, event.clientY);
          }
        });
        el.addEventListener("change", event => {
          const action = event.currentTarget.dataset.action;
          const path = event.currentTarget.dataset.path;
          if (action === "checkbox-toggle") {
            event.stopPropagation();
            setActiveSide(side);
            toggleSelection(side, path);
          }
        });
      });
    }

    function bindRenameEditor(side) {
      const input = document.querySelector(`#${side} .rename-input`);
      if (!input) return;
      input.addEventListener("click", event => event.stopPropagation());
      input.addEventListener("mousedown", event => event.stopPropagation());
      input.addEventListener("keydown", event => {
        event.stopPropagation();
        if (event.key === "Enter") {
          event.preventDefault();
          commitRename(side, input.dataset.renamePath, input.value);
        } else if (event.key === "Escape") {
          event.preventDefault();
          cancelRename(side);
        }
      });
      input.addEventListener("blur", () => commitRename(side, input.dataset.renamePath, input.value));
      requestAnimationFrame(() => {
        input.focus();
        input.select();
      });
    }

    function bindSwipe(side) {
      const element = document.querySelector("#"+side);
      element.onwheel = event => {
        if (Math.abs(event.deltaX) < 35 || Math.abs(event.deltaX) <= Math.abs(event.deltaY) || event.deltaX > 0) return;
        event.preventDefault();
        const pane = state[side];
        const now = Date.now();
        if (now - pane.lastSwipeAt < 700) return;
        const target = parent(pane.path);
        if (target === pane.path) return;
        pane.lastSwipeAt = now;
        go(side, target);
      };
    }

    async function loadPane(side, resetScroll = false, append = false) {
      const pane = state[side];
      const loadSeq = ++pane.loadSeq;
      const requestMode = pane.mode;
      const requestPath = pane.path;
      const previousPath = pane.loadedPath || pane.path;
      const previousEntries = pane.entries;
      pane.message = append ? "加载更多..." : "加载中...";
      pane.loading = true;
      pane.loadingMore = append;
      pane.loadError = "";
      if (!append) {
        pane.entries = [];
        pane.selected.clear();
        pane.cursorPath = "";
        pane.anchorPath = "";
        pane.hasMore = false;
        pane.nextStart = 0;
      }
      renderPane(side, resetScroll);
      try {
        const endpoint = requestMode === "local" ? "/api/local/list?path=" : "/api/netdisk/list?path=";
        const extra = requestMode === "netdisk"
          ? `&start=${append ? pane.nextStart : 0}&limit=${NETDISK_PAGE_SIZE}`
          : (state.showHiddenLocal ? "&show_hidden=1" : "");
        const data = await fetch(endpoint+encodeURIComponent(requestPath)+extra).then(r=>r.json());
        if (loadSeq !== pane.loadSeq || requestMode !== pane.mode) return;
        if (data.error) throw new Error(data.error);
        pane.path = data.path;
        pane.loadedPath = data.path;
        if (append) {
          const existing = new Set(pane.entries.map(entry => entry.path));
          pane.entries = pane.entries.concat((data.entries || []).filter(entry => !existing.has(entry.path)));
        } else {
          pane.entries = data.entries;
          pane.selected.clear();
          pane.cursorPath = "";
          pane.anchorPath = "";
        }
        pane.hasMore = Boolean(data.has_more);
        pane.nextStart = Number(data.next_start || pane.entries.length);
        pane.loading = false;
        pane.loadingMore = false;
        pane.loadError = "";
        pane.message = "";
      } catch (error) {
        if (loadSeq !== pane.loadSeq || requestMode !== pane.mode) return;
        if (!append) {
          pane.path = requestPath;
          pane.loadedPath = "";
          pane.entries = [];
          pane.selected.clear();
          pane.cursorPath = "";
          pane.anchorPath = "";
          pane.hasMore = false;
          pane.nextStart = 0;
        }
        pane.loading = false;
        pane.loadingMore = false;
        pane.loadError = error.message;
        pane.message = "错误：" + error.message;
      }
      renderPane(side);
    }

    function loadMore(side) {
      const pane = state[side];
      if (pane.mode !== "netdisk" || pane.loadingMore || !pane.hasMore) return;
      loadPane(side, false, true);
    }

    function go(side, path) {
      state[side].path = path || "/";
      loadPane(side, true);
    }

    function switchMode(side, mode) {
      const pane = state[side];
      pane.mode = mode;
      pane.path = mode === "local" ? "~/0.common" : (side === "left" ? "/tmp" : "/");
      pane.entries = [];
      pane.loadedPath = "";
      pane.selected.clear();
      pane.cursorPath = "";
      pane.anchorPath = "";
      pane.statuses = {};
      pane.editingPath = "";
      pane.loading = false;
      pane.loadingMore = false;
      pane.hasMore = false;
      pane.nextStart = 0;
      pane.loadError = "";
      pane.loadSeq++;
      pane.message = "";
      setActiveSide(side);
      loadPane(side, true);
      renderPane(otherSide(side));
    }

    function setActiveSide(side) {
      state.activeSide = side;
      document.querySelector("#left")?.classList.toggle("active", side === "left");
      document.querySelector("#right")?.classList.toggle("active", side === "right");
      closeContextMenu();
    }

    function toggleSelection(side, path) {
      const selected = state[side].selected;
      selected.has(path) ? selected.delete(path) : selected.add(path);
      state[side].cursorPath = path;
      state[side].anchorPath = path;
      renderPane(side);
    }

    function selectSingle(side, path) {
      const pane = state[side];
      pane.selected = new Set([path]);
      pane.cursorPath = path;
      pane.anchorPath = path;
      renderPane(side);
    }

    function selectFromPointer(side, path, event) {
      const pane = state[side];
      if (event.shiftKey && pane.anchorPath) {
        selectRange(side, pane.anchorPath, path);
      } else if (event.metaKey || event.ctrlKey) {
        toggleSelection(side, path);
      } else {
        selectSingle(side, path);
      }
    }

    function selectRange(side, fromPath, toPath) {
      const entries = sortedEntries(side);
      const from = entries.findIndex(entry => entry.path === fromPath);
      const to = entries.findIndex(entry => entry.path === toPath);
      if (from < 0 || to < 0) return selectSingle(side, toPath);
      const [start, end] = from < to ? [from, to] : [to, from];
      state[side].selected = new Set(entries.slice(start, end + 1).map(entry => entry.path));
      state[side].cursorPath = toPath;
      renderPane(side);
    }

    function sortPane(side, key) {
      const pane = state[side];
      if (pane.sortKey === key) {
        pane.sortDirection = pane.sortDirection === "asc" ? "desc" : "asc";
      } else {
        pane.sortKey = key;
        pane.sortDirection = "asc";
      }
      renderPane(side);
    }

    async function moveSelected(from, to) {
      const source = state[from], target = state[to];
      if (source.mode !== "netdisk" || target.mode !== "netdisk") {
        source.message = "这个组合请使用复制到另一侧或移动到另一侧";
        renderPane(from);
        return;
      }
      const paths = [...source.selected];
      if (!paths.length) { source.message = "请先选择文件或文件夹"; renderPane(from); return; }
      const targetNames = new Set(target.entries.map(entry => entry.name));
      const conflicts = paths.map(basename).filter(name => targetNames.has(name));
      if (conflicts.length) {
        const suffix = conflicts.length > 3 ? " 等" : "";
        source.message = `错误：目标目录已存在同名项：${conflicts.slice(0, 3).join("、")}${suffix}`;
        renderPane(from);
        return;
      }
      source.message = "移动中...";
      renderPane(from);
      try {
        const data = await fetch("/api/netdisk/move", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths, destination: target.path})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        source.message = "移动完成";
        target.message = "已接收移动项目";
        await Promise.all([loadPane(from), loadPane(to)]);
      } catch (error) {
        source.message = "错误：" + error.message;
        renderPane(from);
      }
    }

    async function transferSelected(from, to, operation) {
      setActiveSide(from);
      const source = state[from], target = state[to];
      if (source.mode === "local" && target.mode === "local") return transferLocalToLocal(from, to, operation);
      if (source.mode === "local" && target.mode === "netdisk") return startUpload(from, to, operation === "move");
      if (source.mode === "netdisk" && target.mode === "local") return downloadSelected(from, to, operation === "move");
      if (source.mode === "netdisk" && target.mode === "netdisk") {
        if (operation === "copy") {
          source.message = "网盘到网盘复制稍后支持；可以先使用移动";
          renderPane(from);
          return;
        }
        return moveSelected(from, to);
      }
    }

    async function transferLocalToLocal(from, to, operation) {
      const source = state[from], target = state[to];
      const paths = [...source.selected];
      if (!paths.length) { source.message = "请先选择本地文件或文件夹"; renderPane(from); return; }
      source.message = operation === "move" ? "移动中..." : "复制中...";
      renderPane(from);
      try {
        const data = await fetch("/api/local/paste", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths, destination: target.path, operation})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        const failed = (data.results || []).filter(result => result.status === "failed");
        const succeeded = (data.results || []).filter(result => result.status !== "failed");
        const message = failed.length ? `完成，${succeeded.length} 项成功，${failed.length} 项失败：${failed[0].message}` : `${operation === "move" ? "已移动" : "已复制"} ${succeeded.length} 项到${to === "left" ? "左侧" : "右侧"}`;
        source.message = message;
        target.message = message;
        const refreshes = operation === "move" ? [loadPane(from), loadPane(to)] : [loadPane(to)];
        await Promise.all(refreshes);
        state[from].message = message;
        state[to].message = message;
      } catch (error) {
        source.message = "错误：" + error.message;
      }
      renderPane(from);
      renderPane(to);
    }

    async function uploadSelected(stageAfterUpload) {
      const sourceSide = state.activeSide;
      const targetSide = otherSide(sourceSide);
      return startUpload(sourceSide, targetSide, stageAfterUpload);
    }

    async function startUpload(sourceSide, targetSide, stageAfterUpload) {
      const source = state[sourceSide], target = state[targetSide];
      if (source.mode !== "local") { source.message = "请先切到本地面板再上传"; renderPane(sourceSide); return; }
      if (target.mode !== "netdisk") { source.message = "另一侧需要是网盘目录，才能上传"; renderPane(sourceSide); return; }
      const paths = [...source.selected];
      if (!paths.length) { source.message = "请先选择本地文件或文件夹"; renderPane(sourceSide); return; }
      if (state.uploadJobId) { source.message = "已有上传任务进行中"; renderPane(sourceSide); return; }
      paths.forEach(path => source.statuses[path] = stageAfterUpload ? "上传并暂存中..." : "上传中...");
      source.message = stageAfterUpload ? "上传并暂存中..." : "上传中...";
      renderPane(sourceSide);
      try {
        const data = await fetch("/api/local/upload", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths, destination: target.path, stage_after_upload: stageAfterUpload})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        state.uploadJobId = data.job_id;
        state.uploadJobSourceSide = sourceSide;
        state.uploadJobTargetSide = targetSide;
        state.uploadJobSnapshot = null;
        state.uploadPanelClosed = false;
        source.message = "上传任务已开始...";
        renderUploadPanel();
        pollUpload();
        state.uploadTimer = setInterval(pollUpload, 1000);
      } catch (error) {
        paths.forEach(path => source.statuses[path] = "失败：" + error.message);
        source.message = "错误：" + error.message;
        renderUploadPanel();
      }
      renderPane(sourceSide);
      renderPane(targetSide);
    }

    async function downloadSelected(from, to, deleteAfterDownload) {
      const source = state[from], target = state[to];
      const paths = [...source.selected];
      if (!paths.length) { source.message = "请先选择网盘文件或文件夹"; renderPane(from); return; }
      if (deleteAfterDownload && !confirm(`下载完成后将从百度网盘删除 ${paths.length} 项，确认继续？`)) return;
      source.message = deleteAfterDownload ? "下载并移动中..." : "下载中...";
      renderPane(from);
      try {
        const data = await fetch("/api/netdisk/download", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths, destination: target.path, delete_after_download: deleteAfterDownload})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        const failed = (data.results || []).filter(result => result.status === "failed");
        const succeeded = (data.results || []).filter(result => result.status !== "failed");
        const message = failed.length ? `完成，${succeeded.length} 项成功，${failed.length} 项失败：${failed[0].message}` : `${deleteAfterDownload ? "已移动" : "已复制"} ${succeeded.length} 项到${to === "left" ? "左侧" : "右侧"}`;
        source.message = message;
        target.message = message;
        const refreshes = deleteAfterDownload ? [loadPane(from), loadPane(to)] : [loadPane(to)];
        await Promise.all(refreshes);
        state[from].message = message;
        state[to].message = message;
      } catch (error) {
        source.message = "错误：" + error.message;
      }
      renderPane(from);
      renderPane(to);
    }

    async function pollUpload() {
      if (!state.uploadJobId) return;
      const sourceSide = state.uploadJobSourceSide || "left";
      const targetSide = state.uploadJobTargetSide || otherSide(sourceSide);
      const source = state[sourceSide], target = state[targetSide];
      try {
        const data = await fetch("/api/local/upload-status?id="+encodeURIComponent(state.uploadJobId)).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        const job = data.job;
        state.uploadJobSnapshot = job;
        Object.assign(source.statuses, job.row_statuses || {});
        const progress = job.total_files ? `${job.done_files}/${job.total_files} ` : "";
        source.message = progress + (job.message || "上传中...");
        renderUploadPanel();
        if (["completed", "failed", "cancelled"].includes(job.status)) {
          clearUploadTimer();
          state.uploadJobId = "";
          state.uploadJobSourceSide = "";
          state.uploadJobTargetSide = "";
          for (const result of job.results || []) {
            source.statuses[result.path] = result.status === "failed" ? "失败：" + result.message : (result.status === "partial" ? "部分完成" : (result.status === "staged" ? "已暂存" : "已上传"));
          }
          const uploaded = (job.results || []).some(result => result.status === "uploaded" || result.status === "staged" || result.status === "partial");
          if (job.status === "completed" || uploaded) {
            source.selected.clear();
            await loadPane(targetSide);
            target.message = job.status === "completed" ? "上传完成，已自动刷新" : "部分上传完成，已自动刷新";
          }
        }
      } catch (error) {
        source.message = "错误：" + error.message;
        renderUploadPanel();
        clearUploadTimer();
        state.uploadJobId = "";
        state.uploadJobSourceSide = "";
        state.uploadJobTargetSide = "";
      }
      renderPane(sourceSide);
      renderPane(targetSide);
    }

    async function cancelUpload() {
      if (!state.uploadJobId) return;
      const jobId = state.uploadJobId;
      const sourceSide = state.uploadJobSourceSide || state.activeSide;
      state[sourceSide].message = "正在取消上传...";
      renderPane(sourceSide);
      await fetch("/api/local/upload-cancel", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({job_id: jobId})});
      await pollUpload();
    }

    function clearUploadTimer() {
      if (state.uploadTimer) clearInterval(state.uploadTimer);
      state.uploadTimer = null;
    }

    function renderUploadPanel() {
      const panel = document.querySelector("#uploadPanel");
      const job = state.uploadJobSnapshot;
      if (!panel || !job || state.uploadPanelClosed) {
        if (panel) panel.classList.remove("open");
        return;
      }
      const total = Number(job.total_files || 0);
      const done = Number(job.done_files || 0);
      const skipped = Number(job.skipped_files || 0);
      const failed = Number(job.failed_files || 0);
      const percent = total ? Math.max(0, Math.min(100, Math.round(done / total * 100))) : 0;
      const statusText = {running: "上传中", completed: "已完成", failed: "有失败", cancelled: "已取消"}[job.status] || job.status || "上传";
      const failures = (job.file_failures || []).slice(-6).map(item => `<li>${esc(basename(item.path || ""))}：${esc(item.message || "")}</li>`).join("");
      const failureLink = failed && job.job_id ? `<a href="/api/local/upload-failures?id=${encodeURIComponent(job.job_id)}" target="_blank">失败清单</a>` : "";
      panel.innerHTML = `
        <div class="upload-panel-head">
          <div class="upload-panel-title">${esc(statusText)}</div>
          <button onclick="closeUploadPanel()">关闭</button>
        </div>
        <div class="upload-panel-body">
          <div class="progress-track"><div class="progress-fill" style="width:${percent}%"></div></div>
          <div class="upload-stats">
            <span>${done}/${total || "-"}</span>
            <span>${percent}%</span>
            <span>跳过 ${skipped}</span>
            <span>失败 ${failed}</span>
          </div>
          <div class="upload-current">${esc(job.message || job.current || "")}</div>
          ${failures ? `<ol class="upload-failures">${failures}</ol>` : ""}
          ${failureLink}
          <div class="muted">清单：${esc(job.manifest_path || "")}</div>
        </div>`;
      panel.classList.add("open");
    }

    function closeUploadPanel() {
      state.uploadPanelClosed = true;
      renderUploadPanel();
    }

    async function trashSelected() {
      const side = state.activeSide;
      const pane = state[side];
      if (pane.mode !== "local") { pane.message = "放入回收站只支持本地面板"; renderPane(side); return; }
      const paths = [...pane.selected];
      if (!paths.length) { pane.message = "请先选择本地文件或文件夹"; renderPane(side); return; }
      paths.forEach(path => pane.statuses[path] = "移入回收站中...");
      pane.message = "正在移入回收站...";
      renderPane(side);
      try {
        const data = await fetch("/api/local/trash", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        const trashed = new Set((data.results || []).filter(result => result.status === "trashed").map(result => result.path));
        for (const result of data.results || []) {
          pane.statuses[result.path] = result.status === "failed" ? "失败：" + result.message : "已放入回收站";
        }
        pane.entries = pane.entries.filter(entry => !trashed.has(entry.path));
        const failed = (data.results || []).filter(result => result.status === "failed").length;
        pane.message = failed ? `完成，${failed} 项失败` : "已放入回收站";
        pane.selected.clear();
      } catch (error) {
        paths.forEach(path => pane.statuses[path] = "失败：" + error.message);
        pane.message = "错误：" + error.message;
      }
      renderPane(side);
    }

    function setLocalClipboard(operation) {
      const side = state.activeSide;
      const pane = state[side];
      if (pane.mode !== "local") {
        pane.message = "剪切和复制只支持本地面板";
        renderPane(side);
        return;
      }
      const paths = [...pane.selected];
      if (!paths.length) {
        pane.message = "请先选择本地文件或文件夹";
        renderPane(side);
        return;
      }
      state.localClipboard = {operation, paths, sourceSide: side};
      pane.message = `${operation === "move" ? "已剪切" : "已复制"} ${paths.length} 项`;
      renderPane("left");
      renderPane("right");
    }

    async function pasteLocalClipboard() {
      const side = state.activeSide;
      const pane = state[side];
      if (pane.mode !== "local") {
        pane.message = "粘贴只支持本地面板";
        renderPane(side);
        return;
      }
      const clip = state.localClipboard;
      if (!clip.paths.length) {
        pane.message = "剪贴板为空";
        renderPane(side);
        return;
      }
      pane.message = clip.operation === "move" ? "移动中..." : "复制中...";
      renderPane(side);
      try {
        const data = await fetch("/api/local/paste", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths: clip.paths, destination: pane.path, operation: clip.operation})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        const failed = (data.results || []).filter(result => result.status === "failed");
        const succeeded = (data.results || []).filter(result => result.status !== "failed");
        const resultMessage = failed.length ? `完成，${succeeded.length} 项成功，${failed.length} 项失败：${failed[0].message}` : `${clip.operation === "move" ? "已移动" : "已复制"} ${succeeded.length} 项`;
        pane.message = resultMessage;
        if (clip.operation === "move" && !failed.length) state.localClipboard = {operation: "", paths: [], sourceSide: ""};
        const sidesToRefresh = new Set([side]);
        if (clip.operation === "move" && state[clip.sourceSide]?.mode === "local") sidesToRefresh.add(clip.sourceSide);
        await Promise.all([...sidesToRefresh].map(item => loadPane(item)));
        state[side].message = resultMessage;
      } catch (error) {
        pane.message = "错误：" + error.message;
      }
      renderPane("left");
      renderPane("right");
    }

    async function createLocalItem(side, kind) {
      const pane = state[side];
      setActiveSide(side);
      if (pane.mode !== "local") {
        pane.message = "新建本地项目需要先切到本地面板";
        renderPane(side);
        return;
      }
      pane.message = kind === "folder" ? "正在新建文件夹..." : "正在新建文本文件...";
      renderPane(side);
      try {
        const data = await fetch("/api/local/create", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({directory: pane.path, kind})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        await loadPane(side);
        pane.selected = new Set([data.path]);
        pane.cursorPath = data.path;
        pane.anchorPath = data.path;
        pane.editingPath = data.path;
        pane.message = "请输入名称";
      } catch (error) {
        pane.message = "错误：" + error.message;
      }
      renderPane(side);
      scrollSelectedIntoView(side);
    }

    function startRename(side = state.activeSide) {
      const pane = state[side];
      setActiveSide(side);
      if (pane.mode !== "local") return renameSelected(side);
      const paths = [...pane.selected];
      if (paths.length !== 1) {
        pane.message = "重命名需要且只能选择一项";
        renderPane(side);
        return;
      }
      pane.editingPath = paths[0];
      pane.message = "请输入新名称";
      renderPane(side);
    }

    function cancelRename(side) {
      const pane = state[side];
      pane.editingPath = "";
      pane.renaming = false;
      renderPane(side);
    }

    async function commitRename(side, path, newName) {
      const pane = state[side];
      if (!pane.editingPath || pane.editingPath !== path || pane.renaming) return;
      const entry = pane.entries.find(item => item.path === path);
      if (!entry) return cancelRename(side);
      const cleanName = String(newName || "").trim();
      if (!cleanName || cleanName === entry.name) return cancelRename(side);
      pane.renaming = true;
      try {
        const data = await fetch("/api/local/rename", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({path, new_name: cleanName})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        pane.editingPath = "";
        pane.renaming = false;
        await loadPane(side);
        pane.selected = new Set([data.path]);
        pane.cursorPath = data.path;
        pane.anchorPath = data.path;
        pane.message = `已重命名为：${cleanName}`;
      } catch (error) {
        pane.renaming = false;
        pane.message = "错误：" + error.message;
      }
      renderPane(side);
      scrollSelectedIntoView(side);
    }

    function activePane() {
      return state[state.activeSide];
    }

    function activePaths() {
      return [...activePane().selected];
    }

    function activeEntry() {
      const paths = activePaths();
      if (paths.length !== 1) return null;
      return activePane().entries.find(entry => entry.path === paths[0]) || null;
    }

    function moveCursor(delta, extend = false) {
      const side = state.activeSide;
      const pane = state[side];
      const entries = sortedEntries(side);
      if (!entries.length) return;
      const currentPath = pane.cursorPath || [...pane.selected][0] || entries[0].path;
      const currentIndex = Math.max(0, entries.findIndex(entry => entry.path === currentPath));
      const nextIndex = Math.max(0, Math.min(entries.length - 1, currentIndex + delta));
      const nextPath = entries[nextIndex].path;
      if (extend) {
        if (!pane.anchorPath) pane.anchorPath = currentPath;
        selectRange(side, pane.anchorPath, nextPath);
      } else {
        selectSingle(side, nextPath);
      }
      scrollSelectedIntoView(side);
    }

    function scrollSelectedIntoView(side) {
      requestAnimationFrame(() => {
        const path = state[side].cursorPath;
        if (!path) return;
        const row = [...document.querySelectorAll(`#${side} tr[data-path]`)].find(item => item.dataset.path === path);
        row?.scrollIntoView({block: "nearest"});
      });
    }

    function openEntry(side = state.activeSide, path = null) {
      const pane = state[side];
      const targetPath = path || [...pane.selected][0];
      if (!targetPath) {
        pane.message = "请选择一项";
        renderPane(side);
        return;
      }
      const entry = pane.entries.find(item => item.path === targetPath);
      if (!entry) return;
      if (entry.isdir) {
        go(side, entry.path);
        return;
      }
      if (pane.mode === "local") {
        selectSingle(side, entry.path);
        setActiveSide(side);
        openSelected();
      } else {
        pane.message = "网盘文件暂不支持直接打开";
        renderPane(side);
      }
    }

    function deleteActive() {
      const side = state.activeSide;
      if (state[side].mode === "local") {
        trashSelected();
      } else {
        deleteSelected(side);
      }
    }

    function renameActive() {
      const side = state.activeSide;
      if (state[side].mode === "local") {
        startRename(side);
      } else {
        renameSelected(side);
      }
    }

    function refreshActive() {
      loadPane(state.activeSide);
    }

    function mkdirActive() {
      if (activePane().mode === "local") createLocalItem(state.activeSide, "folder");
      else mkdir(state.activeSide);
    }

    function showContextMenu(side, x, y) {
      const menu = document.querySelector("#contextMenu");
      const pane = state[side];
      const isLocal = pane.mode === "local";
      const hasSelection = pane.selected.size > 0;
      const singleEntry = activeEntry();
      const items = [];
      const add = (label, action, danger = false) => items.push(`<button class="${danger ? "danger-item" : ""}" onclick="${action}; closeContextMenu()">${label}</button>`);
      const sep = () => items.push("<hr>");
      if (isLocal) {
        addTransferMenuItems(items, side);
        sep();
        add("新建文件夹", `createLocalItem('${side}', 'folder')`);
        add("新建txt文件", `createLocalItem('${side}', 'text')`);
        add("重命名", `startRename('${side}')`);
        sep();
        add("剪切", `setActiveSide('${side}'); setLocalClipboard('move')`);
        add("复制", `setActiveSide('${side}'); setLocalClipboard('copy')`);
        add("粘贴", `setActiveSide('${side}'); pasteLocalClipboard()`);
        sep();
        add("放入回收站", `setActiveSide('${side}'); trashSelected()`, true);
      } else {
        if (singleEntry?.isdir) add("进入目录", `openEntry('${side}')`);
        addTransferMenuItems(items, side);
        sep();
        add("新建文件夹", `mkdir('${side}')`);
        add("重命名", `renameSelected('${side}')`);
        add("删除", `deleteSelected('${side}')`, true);
      }
      sep();
      add("刷新", `loadPane('${side}')`);
      if (!hasSelection) pane.message = "右键菜单：可先选择文件或文件夹";
      menu.innerHTML = items.join("");
      menu.classList.add("open");
      const width = menu.offsetWidth;
      const height = menu.offsetHeight;
      menu.style.left = Math.min(x, window.innerWidth - width - 8) + "px";
      menu.style.top = Math.min(y, window.innerHeight - height - 8) + "px";
    }

    function closeContextMenu() {
      document.querySelector("#contextMenu")?.classList.remove("open");
    }

    function handleGlobalKey(event) {
      const tag = event.target?.tagName;
      const editing = tag === "INPUT" || tag === "TEXTAREA" || event.target?.isContentEditable;
      if (event.key === "Escape") {
        closeContextMenu();
        closePreview();
        if (state.uploadJobId) cancelUpload();
        return;
      }
      if (editing) return;
      if (event.key === "Tab") {
        event.preventDefault();
        setActiveSide(state.activeSide === "left" ? "right" : "left");
        return;
      }
      if (event.key === "ArrowUp" || event.key === "ArrowDown") {
        event.preventDefault();
        moveCursor(event.key === "ArrowUp" ? -1 : 1, event.shiftKey);
        return;
      }
      if (event.key === "Enter") {
        event.preventDefault();
        openEntry();
        return;
      }
      if (event.key === " ") {
        if (isDesktopApp) return;
        event.preventDefault();
        previewSelected();
        return;
      }
      if (event.key === "Backspace" || (event.metaKey && event.key === "ArrowUp")) {
        event.preventDefault();
        go(state.activeSide, parent(activePane().path));
        return;
      }
      if (event.key === "Delete" || (event.metaKey && event.key === "Backspace")) {
        event.preventDefault();
        deleteActive();
        return;
      }
      if (event.metaKey && event.key.toLowerCase() === "r") {
        event.preventDefault();
        refreshActive();
        return;
      }
      if (event.metaKey && event.key.toLowerCase() === "n") {
        event.preventDefault();
        mkdirActive();
        return;
      }
      if (event.metaKey && event.key.toLowerCase() === "x") {
        event.preventDefault();
        setLocalClipboard("move");
        return;
      }
      if (event.metaKey && event.key.toLowerCase() === "c") {
        event.preventDefault();
        setLocalClipboard("copy");
        return;
      }
      if (event.metaKey && event.key.toLowerCase() === "v") {
        event.preventDefault();
        pasteLocalClipboard();
        return;
      }
    }

    function selectedLocalFile() {
      const pane = activePane();
      const paths = [...pane.selected];
      if (pane.mode !== "local" || paths.length !== 1) throw new Error("请选择一个本地文件");
      const entry = pane.entries.find(item => item.path === paths[0]);
      if (!entry || entry.isdir) throw new Error("请选择文件，文件夹暂不支持预览或打开");
      return paths[0];
    }

    function previewableLocalFile() {
      const pane = activePane();
      const paths = [...pane.selected];
      if (pane.mode !== "local" || paths.length !== 1) return "";
      const entry = pane.entries.find(item => item.path === paths[0]);
      if (!entry || entry.isdir) return "";
      return paths[0];
    }

    async function previewSelected() {
      const side = state.activeSide;
      const pane = state[side];
      try {
        const path = previewableLocalFile();
        if (!path) return;
        pane.message = "生成预览中...";
        renderPane(side);
        const data = await fetch("/api/local/preview?path="+encodeURIComponent(path)).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        state.previewPath = path;
        renderPreview(data);
        pane.message = "";
      } catch (error) {
        pane.message = "错误：" + error.message;
      }
      renderPane(side);
    }

    async function openSelected() {
      const side = state.activeSide;
      const pane = state[side];
      try {
        const path = selectedLocalFile();
        const data = await fetch("/api/local/open", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({path})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        pane.message = "已调用系统默认应用打开";
      } catch (error) {
        pane.message = "错误：" + error.message;
      }
      renderPane(side);
    }

    async function openPreviewFile() {
      if (!state.previewPath) return;
      await fetch("/api/local/open", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({path: state.previewPath})});
    }

    function closePreview() {
      document.querySelector("#previewOverlay").classList.remove("open");
      document.querySelector("#previewBody").innerHTML = "";
    }

    function renderPreview(data) {
      const overlay = document.querySelector("#previewOverlay");
      const title = document.querySelector("#previewTitle");
      const body = document.querySelector("#previewBody");
      title.textContent = data.name || "预览";
      if (data.kind === "image" || data.kind === "quicklook-image") {
        body.innerHTML = `<img src="${esc(data.url)}" alt="">`;
      } else if (data.kind === "pdf") {
        body.innerHTML = `<iframe src="${esc(data.url)}"></iframe>`;
      } else if (data.kind === "video") {
        body.innerHTML = `<video controls src="${esc(data.url)}"></video>`;
      } else if (data.kind === "audio") {
        body.innerHTML = `<audio controls src="${esc(data.url)}"></audio>`;
      } else if (data.kind === "text") {
        body.innerHTML = `<pre class="preview-text">${esc(data.content || "")}</pre>`;
      } else {
        body.innerHTML = `<div class="preview-message">${esc(data.message || "暂不支持预览")}</div>`;
      }
      overlay.classList.add("open");
    }

    async function renameSelected(side) {
      const pane = state[side];
      if (pane.mode === "local") {
        startRename(side);
        return;
      }
      const paths = [...pane.selected];
      if (paths.length !== 1) {
        pane.message = "重命名需要且只能选择一项";
        renderPane(side);
        return;
      }
      const path = paths[0];
      const oldName = basename(path);
      const newName = prompt("新名称", oldName);
      if (!newName || newName === oldName) return;
      pane.message = "重命名中...";
      renderPane(side);
      try {
        const data = await fetch("/api/netdisk/rename", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({path, new_name:newName})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        await loadPane(side);
        pane.message = `已重命名为：${newName}`;
      } catch (error) {
        pane.message = "错误：" + error.message;
        renderPane(side);
      }
    }

    async function deleteSelected(side) {
      const pane = state[side];
      if (pane.mode === "local") {
        setActiveSide(side);
        await trashSelected();
        return;
      }
      const paths = [...pane.selected];
      if (!paths.length) {
        pane.message = "请选择要删除的文件或文件夹";
        renderPane(side);
        return;
      }
      const names = paths.map(basename);
      const preview = names.slice(0, 3).join("、") + (names.length > 3 ? " 等" : "");
      if (!confirm(`确定从百度网盘删除 ${paths.length} 项？\\n${preview}\\n\\n此操作不可恢复。`)) return;
      pane.message = "删除中...";
      renderPane(side);
      try {
        const data = await fetch("/api/netdisk/delete", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({paths})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        await loadPane(side);
        pane.message = `已删除 ${paths.length} 项`;
      } catch (error) {
        pane.message = "错误：" + error.message;
        renderPane(side);
      }
    }

    async function mkdir(side) {
      if (state[side].mode === "local") {
        createLocalItem(side, "folder");
        return;
      }
      const name = prompt("新文件夹名称");
      if (!name) return;
      const pane = state[side];
      try {
        const data = await fetch("/api/netdisk/mkdir", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({path:pane.path, name})}).then(r=>r.json());
        if (data.error) throw new Error(data.error);
        pane.message = "已创建：" + data.path;
        await loadPane(side);
      } catch (error) {
        pane.message = "错误：" + error.message;
        renderPane(side);
      }
    }

    function toggleHiddenLocal(checked) {
      state.showHiddenLocal = Boolean(checked);
      localStorage.setItem("showHiddenLocal", state.showHiddenLocal ? "1" : "0");
      for (const side of ["left", "right"]) {
        if (state[side].mode === "local") loadPane(side);
      }
    }

    const showHiddenBox = document.querySelector("#showHiddenLocal");
    if (showHiddenBox) showHiddenBox.checked = state.showHiddenLocal;
    renderPane("left"); renderPane("right");
    loadPane("left", true); loadPane("right", true);
    document.addEventListener("keydown", handleGlobalKey);
    document.addEventListener("click", event => {
      if (!event.target.closest("#contextMenu")) closeContextMenu();
    });
  </script>
</body>
</html>"""
