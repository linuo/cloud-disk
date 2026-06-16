from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
import secrets
from typing import Any, Iterable
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .auth import TokenStore
from .config import Config


FILE_API = "https://pan.baidu.com/rest/2.0/xpan/file"
UPLOAD_API = "https://d.pcs.baidu.com/rest/2.0/pcs/superfile2"
CHUNK_SIZE = 4 * 1024 * 1024


class BaiduApiError(RuntimeError):
    pass


class BaiduClient:
    def __init__(self, config: Config):
        self.config = config
        self.tokens = TokenStore(config)

    def upload_file(self, local_path: Path, remote_path: str) -> None:
        remote_path = normalize_remote_path(remote_path)
        self.ensure_directory(str(PurePosixPath(remote_path).parent))
        block_list = file_block_md5s(local_path)
        size = local_path.stat().st_size
        precreate = self._post_file(
            "precreate",
            path=remote_path,
            size=str(size),
            isdir="0",
            autoinit="1",
            block_list=json.dumps(block_list),
            rtype="3",
        )
        upload_id = str(precreate["uploadid"])
        required_parts = {int(index) for index in precreate.get("block_list", [])}
        with local_path.open("rb") as file:
            for index, chunk in enumerate(iter_chunks(file)):
                if index in required_parts:
                    self._upload_chunk(remote_path, upload_id, index, chunk)
        self._post_file(
            "create",
            path=remote_path,
            size=str(size),
            isdir="0",
            uploadid=upload_id,
            block_list=json.dumps(block_list),
            rtype="3",
        )
        self.verify_file(remote_path, size)

    def ensure_directory(self, remote_dir: str) -> None:
        path = PurePosixPath(normalize_remote_path(remote_dir))
        current = PurePosixPath("/")
        for part in path.parts[1:]:
            current /= part
            try:
                self._post_file("create", path=str(current), isdir="1", rtype="3")
            except BaiduApiError as error:
                # errno -8 means the directory already exists.
                if "errno=-8" not in str(error):
                    raise

    def verify_file(self, remote_path: str, expected_size: int) -> None:
        path = PurePosixPath(normalize_remote_path(remote_path))
        start = 0
        limit = 1000
        while True:
            payload = self._get_file("list", dir=str(path.parent), start=str(start), limit=str(limit))
            entries = payload.get("list", [])
            for entry in entries:
                if entry.get("path") == str(path) and int(entry.get("size", -1)) == expected_size:
                    return
            if len(entries) < limit:
                break
            start += limit
        raise BaiduApiError(f"Upload verification failed for {remote_path}")

    def _upload_chunk(self, remote_path: str, upload_id: str, index: int, chunk: bytes) -> None:
        query = {
            "method": "upload",
            "type": "tmpfile",
            "access_token": self.tokens.access_token(),
            "path": remote_path,
            "uploadid": upload_id,
            "partseq": str(index),
        }
        body, content_type = encode_multipart("file", f"part-{index}", chunk)
        request = Request(
            f"{UPLOAD_API}?{urlencode(query)}",
            data=body,
            headers={"Content-Type": content_type},
            method="POST",
        )
        self._read_json(request)

    def _post_file(self, method: str, **fields: str) -> dict[str, Any]:
        query = urlencode({"method": method, "access_token": self.tokens.access_token()})
        request = Request(
            f"{FILE_API}?{query}",
            data=urlencode(fields).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        return self._read_json(request)

    def _get_file(self, method: str, **fields: str) -> dict[str, Any]:
        fields.update(method=method, access_token=self.tokens.access_token())
        return self._read_json(Request(f"{FILE_API}?{urlencode(fields)}"))

    @staticmethod
    def _read_json(request: Request) -> dict[str, Any]:
        with urlopen(request, timeout=60) as response:
            payload = json.load(response)
        errno = int(payload.get("errno", 0))
        if errno != 0:
            raise BaiduApiError(f"Baidu API error: errno={errno}, payload={payload}")
        return payload


def normalize_remote_path(value: str) -> str:
    normalized = str(PurePosixPath("/" + value.strip("/")))
    return normalized if normalized.startswith("/") else f"/{normalized}"


def join_remote_path(root: str, relative_path: Path) -> str:
    return normalize_remote_path(str(PurePosixPath(root) / PurePosixPath(relative_path.as_posix())))


def file_block_md5s(path: Path) -> list[str]:
    with path.open("rb") as file:
        return [hashlib.md5(chunk).hexdigest() for chunk in iter_chunks(file)]


def iter_chunks(file: Any) -> Iterable[bytes]:
    while True:
        chunk = file.read(CHUNK_SIZE)
        if not chunk:
            return
        yield chunk


def encode_multipart(field: str, filename: str, data: bytes) -> tuple[bytes, str]:
    boundary = f"----cloud-disk-{secrets.token_hex(12)}"
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{field}"; filename="{filename}"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--\r\n".encode()
    return body, f"multipart/form-data; boundary={boundary}"
