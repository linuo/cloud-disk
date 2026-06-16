from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import subprocess
import threading
import time
from tempfile import TemporaryDirectory
import unittest

from cloud_disk.baidu import join_remote_path, normalize_remote_path
from cloud_disk.config import Config
from cloud_disk.dashboard import (
    count_uploadable_files,
    create_local_item,
    download_netdisk_item,
    normalize_remote_item_path,
    paste_local_items,
    preview_local_file,
    rename_local_item,
    resolve_local_file,
    stage_manual_item,
    trash_local_items,
    upload_local_item,
    upload_failure_report,
    upload_manifest_path,
    validate_remote_name,
)
from cloud_disk.history import HistoryStore
from cloud_disk.mcp_baidu import McpBaiduClient, describe_filemanager_error
from cloud_disk.watcher import Watcher


class RecordingClient:
    def __init__(self) -> None:
        self.uploads: list[tuple[Path, str]] = []
        self.remote_matches: set[str] = set()

    def upload_file(self, local_path: Path, remote_path: str, on_verifying=None) -> None:
        self.uploads.append((local_path, remote_path))
        if on_verifying:
            on_verifying()
        return type(
            "Verification",
            (),
            {"summary": "test verified", "local_md5": "local", "remote_md5": "remote", "fs_id": "1"},
        )()

    def remote_file_matches(self, remote_path: str, expected_size: int, local_path=None) -> bool:
        if remote_path in self.remote_matches:
            return True
        raise FileNotFoundError(remote_path)

    def create_directory(self, remote_path: str) -> None:
        return None


class RecordingDownloadClient:
    def __init__(self) -> None:
        self.downloads: list[tuple[str, Path]] = []
        self.entries = {
            "/remote/show": {"path": "/remote/show", "isdir": 1},
            "/remote/show/a.txt": {"path": "/remote/show/a.txt", "isdir": 0},
            "/remote/show/season": {"path": "/remote/show/season", "isdir": 1},
            "/remote/show/season/b.txt": {"path": "/remote/show/season/b.txt", "isdir": 0},
        }

    def find_item(self, remote_path: str) -> dict[str, object]:
        return self.entries[remote_path]

    def list_directory(self, remote_path: str, limit: int = 1000) -> dict[str, object]:
        children = {
            "/remote/show": [{"path": "/remote/show/a.txt"}, {"path": "/remote/show/season"}],
            "/remote/show/season": [{"path": "/remote/show/season/b.txt"}],
        }
        return {"entries": children.get(remote_path, [])}

    def download_file(self, remote_path: str, local_path: Path) -> None:
        self.downloads.append((remote_path, local_path))
        local_path.parent.mkdir(parents=True, exist_ok=True)
        local_path.write_text(remote_path, encoding="utf-8")


class PathTests(unittest.TestCase):
    def test_remote_paths(self) -> None:
        self.assertEqual(normalize_remote_path("/"), "/")
        self.assertEqual(join_remote_path("/", Path("photos/2026/a.jpg")), "/photos/2026/a.jpg")
        self.assertEqual(join_remote_path("/apps/cloud-disk", Path("a.txt")), "/apps/cloud-disk/a.txt")

    def test_describes_duplicate_move_error(self) -> None:
        message = describe_filemanager_error(
            {
                "errno": 12,
                "info": [{"errno": -8, "path": "/tmp/追@[人人资源网：www.rrzyw.cn]随.mkv"}],
            }
        )
        self.assertEqual(message, "目标目录已存在同名项：追@[人人资源网：www.rrzyw.cn]随.mkv")

    def test_trash_local_items_and_protect_root(self) -> None:
        with TemporaryDirectory() as raw_dir:
            source = Path(raw_dir) / "trash-me.txt"
            source.write_text("trash", encoding="utf-8")
            trashed: list[Path] = []

            results = trash_local_items([str(source), "/"], trash=trashed.append)

            self.assertEqual(results[0]["status"], "trashed")
            self.assertEqual(trashed, [source.resolve()])
            self.assertEqual(results[1]["status"], "failed")

    def test_paste_local_items_copies_and_moves_without_overwrite(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            source = base / "source.txt"
            source.write_text("copy me", encoding="utf-8")
            destination = base / "destination"
            destination.mkdir()

            copied = paste_local_items([str(source)], str(destination), "copy")

            self.assertEqual(copied[0]["status"], "copied")
            self.assertTrue(source.exists())
            self.assertEqual((destination / "source.txt").read_text(encoding="utf-8"), "copy me")
            conflict = paste_local_items([str(source)], str(destination), "copy")
            self.assertEqual(conflict[0]["status"], "failed")

            moved_source = base / "move.txt"
            moved_source.write_text("move me", encoding="utf-8")
            moved = paste_local_items([str(moved_source)], str(destination), "move")

            self.assertEqual(moved[0]["status"], "moved")
            self.assertFalse(moved_source.exists())
            self.assertEqual((destination / "move.txt").read_text(encoding="utf-8"), "move me")

    def test_paste_local_items_rejects_directory_into_itself(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            folder = base / "folder"
            nested = folder / "nested"
            nested.mkdir(parents=True)

            result = paste_local_items([str(folder)], str(nested), "copy")

            self.assertEqual(result[0]["status"], "failed")
            self.assertIn("子目录", result[0]["message"])

    def test_create_and_rename_local_items(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)

            folder = create_local_item(base, "folder")
            second_folder = create_local_item(base, "folder")
            text_file = create_local_item(base, "text")

            self.assertEqual(folder.name, "新建文件夹")
            self.assertEqual(second_folder.name, "新建文件夹 2")
            self.assertEqual(text_file.name, "新建文本.txt")
            renamed = rename_local_item(text_file, "notes.txt")
            self.assertFalse(text_file.exists())
            self.assertTrue(renamed.exists())
            with self.assertRaises(FileExistsError):
                rename_local_item(renamed, folder.name)
            with self.assertRaises(ValueError):
                rename_local_item(renamed, "bad/name.txt")

    def test_download_netdisk_item_recurses_directories(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            client = RecordingDownloadClient()

            count = download_netdisk_item(client, "/remote/show", base)

            self.assertEqual(count, 2)
            self.assertEqual(
                client.downloads,
                [
                    ("/remote/show/a.txt", base / "show" / "a.txt"),
                    ("/remote/show/season/b.txt", base / "show" / "season" / "b.txt"),
                ],
            )
            self.assertEqual((base / "show" / "season" / "b.txt").read_text(encoding="utf-8"), "/remote/show/season/b.txt")

    def test_remote_item_validation_protects_root_and_names(self) -> None:
        self.assertEqual(normalize_remote_item_path("/tmp/a.txt"), "/tmp/a.txt")
        self.assertEqual(validate_remote_name("renamed.txt"), "renamed.txt")
        with self.assertRaises(ValueError):
            normalize_remote_item_path("/")
        with self.assertRaises(ValueError):
            validate_remote_name("nested/name.txt")

    def test_rename_and_delete_filemanager_payloads(self) -> None:
        client = object.__new__(McpBaiduClient)
        calls: list[tuple[str, dict[str, str]]] = []
        client._filemanager = lambda operation, **fields: calls.append((operation, fields)) or {"errno": 0}

        client.rename_item("/tmp/old.txt", "new.txt")
        client.delete_items(["/tmp/new.txt", "/tmp/folder"])

        self.assertEqual(calls[0][0], "rename")
        self.assertIn('"newname": "new.txt"', calls[0][1]["filelist"])
        self.assertEqual(calls[1][0], "delete")
        self.assertEqual(calls[1][1]["filelist"], '["/tmp/new.txt", "/tmp/folder"]')

    def test_ensure_directory_uses_cache(self) -> None:
        client = object.__new__(McpBaiduClient)
        client._ensured_dirs = {"/"}
        client.should_cancel = lambda: False
        client.logger = lambda message: None
        calls: list[str] = []
        client._post_file = lambda method, **fields: calls.append(fields["path"]) or {"errno": 0}

        client.ensure_directory("/tmp/show")
        client.ensure_directory("/tmp/show")
        client.ensure_directory("/tmp/show/season1")

        self.assertEqual(calls, ["/tmp", "/tmp/show", "/tmp/show/season1"])

    def test_list_directory_falls_back_to_listall_on_timeout(self) -> None:
        client = object.__new__(McpBaiduClient)
        client.logger = lambda message: None
        calls: list[str] = []

        def fake_get_file(method: str, **fields: str) -> dict[str, object]:
            calls.append(method)
            raise subprocess.TimeoutExpired(["curl"], 210)

        def fake_get_multimedia(method: str, **fields: str) -> dict[str, object]:
            calls.append(method)
            self.assertEqual(fields["path"], "/tmp/photos")
            self.assertEqual(fields["recursion"], "0")
            return {
                "list": [
                    {
                        "path": "/tmp/photos/a.jpg",
                        "server_filename": "a.jpg",
                        "isdir": 0,
                        "size": 12,
                        "server_mtime": 1,
                        "fs_id": 9,
                    }
                ]
            }

        client._get_file = fake_get_file
        client._get_multimedia = fake_get_multimedia

        result = client.list_directory("/tmp/photos")

        self.assertEqual(calls, ["list", "listall"])
        self.assertEqual(result["entries"][0]["name"], "a.jpg")
        self.assertFalse(result["has_more"])

    def test_remote_file_matches_requires_md5(self) -> None:
        with TemporaryDirectory() as raw_dir:
            local = Path(raw_dir) / "a.jpg"
            local.write_bytes(b"hello-content")
            from cloud_disk.mcp_baidu import file_md5

            local_md5 = file_md5(local)

            def make_client(remote_md5: str | None, size: int):
                client = object.__new__(McpBaiduClient)
                client.logger = lambda message: None
                client._dir_snapshots = {}
                entry = {"path": "/tmp/photos/a.jpg", "isdir": 0, "size": size}
                if remote_md5 is not None:
                    entry["md5"] = remote_md5
                client._get_file = lambda method, **fields: {"list": [entry]}
                return client

            # same size + matching hex md5 -> skip
            self.assertTrue(
                make_client(local_md5, len(b"hello-content")).remote_file_matches(
                    "/tmp/photos/a.jpg", len(b"hello-content"), local
                )
            )
            # same size, different md5 -> re-upload
            self.assertFalse(
                make_client("0" * 32, len(b"hello-content")).remote_file_matches(
                    "/tmp/photos/a.jpg", len(b"hello-content"), local
                )
            )
            # same size, obfuscated (non-hex) md5 -> strict re-upload
            self.assertFalse(
                make_client("not-a-real-md5", len(b"hello-content")).remote_file_matches(
                    "/tmp/photos/a.jpg", len(b"hello-content"), local
                )
            )
            # different size -> re-upload
            self.assertFalse(
                make_client(local_md5, 999).remote_file_matches(
                    "/tmp/photos/a.jpg", len(b"hello-content"), local
                )
            )
            # absent remote file -> FileNotFoundError
            absent = object.__new__(McpBaiduClient)
            absent.logger = lambda message: None
            absent._dir_snapshots = {}
            absent._get_file = lambda method, **fields: {"list": []}
            with self.assertRaises(FileNotFoundError):
                absent.remote_file_matches("/tmp/photos/a.jpg", len(b"hello-content"), local)

    def test_list_directory_falls_back_to_upload_manifest_cache(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            manifest_root = config.data_dir / "manual-upload-tasks"
            manifest_root.mkdir(parents=True)
            (manifest_root / "abc.json").write_text(
                json.dumps(
                    {
                        "schema": 1,
                        "files": {
                            "/local/a.jpg": {
                                "status": "uploaded",
                                "remote_path": "/tmp/photos/a.jpg",
                                "size": 12,
                                "updated_at": "2026-06-10T02:52:55+00:00",
                            },
                            "/local/nested/b.jpg": {
                                "status": "uploaded",
                                "remote_path": "/tmp/photos/nested/b.jpg",
                                "size": 34,
                                "updated_at": "2026-06-10T02:53:55+00:00",
                            },
                            "/local/bad.jpg": {
                                "status": "failed",
                                "remote_path": "/tmp/photos/bad.jpg",
                                "size": 56,
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )
            client = object.__new__(McpBaiduClient)
            client.config = config
            client.logger = lambda message: None
            client._get_file = lambda method, **fields: (_ for _ in ()).throw(subprocess.TimeoutExpired(["curl"], 30))
            client._get_multimedia = lambda method, **fields: (_ for _ in ()).throw(subprocess.TimeoutExpired(["curl"], 30))

            result = client.list_directory("/tmp/photos")

            self.assertEqual([entry["name"] for entry in result["entries"]], ["nested", "a.jpg"])
            self.assertEqual(result["entries"][0]["isdir"], 1)
            self.assertEqual(result["entries"][1]["size"], 12)
            self.assertFalse(result["has_more"])

    def test_list_directory_paginates_manifest_cache(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            local_root = base / "photos"
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            manifest_root = config.data_dir / "manual-upload-tasks"
            manifest_root.mkdir(parents=True)
            files = {
                str(local_root / f"{index:03}.jpg"): {
                    "status": "uploaded",
                    "remote_path": f"/tmp/photos/{index:03}.jpg",
                    "size": index,
                    "updated_at": "2026-06-10T02:52:55+00:00",
                }
                for index in range(105)
            }
            (manifest_root / "abc.json").write_text(
                json.dumps({"schema": 1, "destination": "/tmp", "paths": [str(local_root)], "files": files}),
                encoding="utf-8",
            )
            client = object.__new__(McpBaiduClient)
            client.config = config
            client.logger = lambda message: None

            first = client.list_directory("/tmp/photos", start=0, limit=100)
            second = client.list_directory("/tmp/photos", start=100, limit=100)

            self.assertEqual(len(first["entries"]), 100)
            self.assertTrue(first["has_more"])
            self.assertEqual(first["next_start"], 100)
            self.assertEqual(len(second["entries"]), 5)
            self.assertFalse(second["has_more"])

    def test_list_directory_uses_manifest_first_for_uploaded_root(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            local_root = base / "photos"
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            manifest_root = config.data_dir / "manual-upload-tasks"
            manifest_root.mkdir(parents=True)
            (manifest_root / "abc.json").write_text(
                json.dumps(
                    {
                        "schema": 1,
                        "destination": "/tmp",
                        "paths": [str(local_root)],
                        "files": {
                            str(local_root / "a.jpg"): {
                                "status": "uploaded",
                                "remote_path": "/tmp/photos/a.jpg",
                                "size": 12,
                                "updated_at": "2026-06-10T02:52:55+00:00",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            client = object.__new__(McpBaiduClient)
            client.config = config
            client.logger = lambda message: None
            client._get_file = lambda method, **fields: self.fail("不应请求百度 list")
            client._get_multimedia = lambda method, **fields: self.fail("不应请求百度 listall")

            result = client.list_directory("/tmp/photos")

            self.assertEqual(result["entries"][0]["name"], "a.jpg")

    def test_local_preview_text_and_directory_rejection(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            source = base / "note.md"
            source.write_text("# hello", encoding="utf-8")

            preview = preview_local_file(config, source)

            self.assertEqual(preview["kind"], "text")
            self.assertEqual(preview["content"], "# hello")
            with self.assertRaises(ValueError):
                resolve_local_file(base)

    def test_count_uploadable_files_skips_ds_store(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            (base / "a.txt").write_text("a", encoding="utf-8")
            (base / ".DS_Store").write_text("skip", encoding="utf-8")
            nested = base / "nested"
            nested.mkdir()
            (nested / "b.txt").write_text("b", encoding="utf-8")

            self.assertEqual(count_uploadable_files(base), 2)

    def test_upload_directory_recurses_and_skips_remote_matches(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            folder = base / "show"
            nested = folder / "season"
            nested.mkdir(parents=True)
            first = folder / "a.txt"
            second = nested / "b.txt"
            first.write_text("a", encoding="utf-8")
            second.write_text("b", encoding="utf-8")
            client = RecordingClient()
            client.remote_matches.add("/tmp/show/a.txt")
            manifest_path = upload_manifest_path(config, [str(folder)], "/tmp", False)
            manifest = {"schema": 1, "files": {}}

            count = upload_local_item(client, folder, "/tmp", manifest_path=manifest_path, manifest=manifest)

            self.assertEqual(count, 2)
            self.assertEqual(client.uploads, [(second, "/tmp/show/season/b.txt")])
            self.assertEqual(manifest["files"][str(first)]["status"], "skipped")
            self.assertEqual(manifest["files"][str(second)]["status"], "uploaded")
            self.assertTrue(manifest_path.exists())

    def test_upload_directory_runs_files_in_parallel(self) -> None:
        class ParallelClient(RecordingClient):
            def __init__(self) -> None:
                super().__init__()
                self.lock = threading.Lock()
                self.active = 0
                self.max_active = 0

            def upload_file(self, local_path: Path, remote_path: str, on_verifying=None) -> object:
                with self.lock:
                    self.active += 1
                    self.max_active = max(self.max_active, self.active)
                try:
                    time.sleep(0.05)
                    return super().upload_file(local_path, remote_path, on_verifying=on_verifying)
                finally:
                    with self.lock:
                        self.active -= 1

        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            folder = base / "photos"
            folder.mkdir()
            for index in range(8):
                (folder / f"{index}.txt").write_text(str(index), encoding="utf-8")
            client = ParallelClient()
            manifest_path = base / "manifest.json"
            manifest = {"schema": 1, "files": {}}

            count = upload_local_item(client, folder, "/tmp", manifest_path=manifest_path, manifest=manifest)

            self.assertEqual(count, 8)
            self.assertGreaterEqual(client.max_active, 2)
            self.assertEqual(len(manifest["files"]), 8)

    def test_upload_failure_report_reads_manifest(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            manifest_path = config.data_dir / "manual-upload-tasks" / "abc.json"
            manifest_path.parent.mkdir(parents=True)
            manifest_path.write_text(
                '{"schema":1,"destination":"/tmp","files":{"/local/a.txt":{"status":"failed","remote_path":"/tmp/a.txt","message":"boom"}}}',
                encoding="utf-8",
            )

            report = upload_failure_report(config, "abc")

            self.assertIn("失败文件数：1", report)
            self.assertIn("/local/a.txt", report)
            self.assertIn("boom", report)


class WatcherTests(unittest.TestCase):
    def test_manual_upload_stages_selected_file(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/tmp",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            source = base / "outside" / "manual.txt"
            source.parent.mkdir()
            source.write_text("manual", encoding="utf-8")

            staged_path = stage_manual_item(config, source, "/tmp", 1)

            self.assertFalse(source.exists())
            self.assertTrue(staged_path.exists())
            store = HistoryStore(config.database_path)
            try:
                uploads = store.list_uploads()
            finally:
                store.close()
            self.assertEqual(uploads[0]["status"], "staged")
            self.assertEqual(uploads[0]["remote_path"], "/tmp/manual.txt")

    def test_recursively_uploads_stable_files_once(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            nested = config.inbox / "photos" / "2026"
            nested.mkdir(parents=True)
            file = nested / "a.jpg"
            file.write_bytes(b"example")
            client = RecordingClient()
            watcher = Watcher(config, client)

            watcher.scan_once(now=0)
            watcher.scan_once(now=9)
            self.assertEqual(client.uploads, [])
            watcher.scan_once(now=10)
            self.assertEqual(client.uploads, [(file, "/photos/2026/a.jpg")])
            self.assertFalse(file.exists())
            self.assertTrue((config.staging_dir / "photos" / "2026" / "a.jpg").exists())
            watcher.scan_once(now=20)
            self.assertEqual(len(client.uploads), 1)

    def test_changed_file_waits_until_stable_again(self) -> None:
        with TemporaryDirectory() as raw_dir:
            base = Path(raw_dir)
            config = Config(
                app_key="key",
                secret_key="secret",
                access_token="token",
                redirect_uri="oob",
                remote_root="/",
                mcp_server_dir=base / "mcp",
                inbox=base / "inbox",
                data_dir=base / ".cloud-disk",
                staging_dir=base / "staging",
                stable_seconds=10,
                poll_seconds=2,
                retry_seconds=60,
                retention_days=7,
            )
            config.inbox.mkdir()
            file = config.inbox / "a.txt"
            file.write_text("one", encoding="utf-8")
            client = RecordingClient()
            watcher = Watcher(config, client)

            watcher.scan_once(now=0)
            file.write_text("changed", encoding="utf-8")
            watcher.scan_once(now=8)
            watcher.scan_once(now=17)
            self.assertEqual(client.uploads, [])
            watcher.scan_once(now=18)
            self.assertEqual(client.uploads, [(file, "/a.txt")])
            self.assertFalse(file.exists())
            self.assertTrue((config.staging_dir / "a.txt").exists())


if __name__ == "__main__":
    unittest.main()
