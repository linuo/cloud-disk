from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
from typing import Any


SCHEMA = """
CREATE TABLE IF NOT EXISTS uploads (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    relative_path TEXT NOT NULL,
    remote_path TEXT NOT NULL DEFAULT '',
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    status TEXT NOT NULL,
    verification TEXT NOT NULL DEFAULT '',
    local_md5 TEXT NOT NULL DEFAULT '',
    remote_md5 TEXT NOT NULL DEFAULT '',
    fs_id TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    retry_requested INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL DEFAULT '',
    finished_at TEXT NOT NULL DEFAULT '',
    duration_seconds REAL,
    hidden INTEGER NOT NULL DEFAULT 0,
    staged_path TEXT NOT NULL DEFAULT '',
    staged_at TEXT NOT NULL DEFAULT '',
    cleanup_at TEXT NOT NULL DEFAULT '',
    trashed_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(relative_path, size, mtime_ns)
);
CREATE INDEX IF NOT EXISTS uploads_updated_at_idx ON uploads(updated_at DESC);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT OR IGNORE INTO settings(key, value) VALUES ('paused', '0');
"""


class HistoryStore:
    def __init__(self, path: Path, legacy_state_path: Path | None = None):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path, timeout=10)
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(SCHEMA)
        self._migrate_columns()
        if legacy_state_path:
            self._migrate_legacy(legacy_state_path)

    def close(self) -> None:
        self.connection.close()

    def is_paused(self) -> bool:
        row = self.connection.execute("SELECT value FROM settings WHERE key = 'paused'").fetchone()
        return bool(row and row["value"] == "1")

    def set_paused(self, paused: bool) -> None:
        self.connection.execute(
            "INSERT INTO settings(key, value) VALUES ('paused', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            ("1" if paused else "0",),
        )
        self.connection.commit()

    def already_verified(self, relative_path: Path, fingerprint: Any) -> bool:
        row = self.connection.execute(
            "SELECT status FROM uploads WHERE relative_path = ? AND size = ? AND mtime_ns = ?",
            (relative_path.as_posix(), fingerprint.size, fingerprint.mtime_ns),
        ).fetchone()
        return bool(row and row["status"] in ("verified", "staged", "trashed", "legacy_verified"))

    def retry_requested(self, relative_path: Path, fingerprint: Any) -> bool:
        row = self.connection.execute(
            "SELECT retry_requested FROM uploads WHERE relative_path = ? AND size = ? AND mtime_ns = ?",
            (relative_path.as_posix(), fingerprint.size, fingerprint.mtime_ns),
        ).fetchone()
        return bool(row and row["retry_requested"])

    def mark_status(
        self,
        relative_path: Path,
        fingerprint: Any,
        status: str,
        remote_path: str = "",
        error: str = "",
    ) -> None:
        self.connection.execute(
            """
            INSERT INTO uploads(relative_path, remote_path, size, mtime_ns, status, error, started_at, finished_at)
            VALUES (
                ?, ?, ?, ?, ?, ?,
                CASE WHEN ? = 'uploading' THEN CURRENT_TIMESTAMP ELSE '' END,
                CASE WHEN ? = 'failed' THEN CURRENT_TIMESTAMP ELSE '' END
            )
            ON CONFLICT(relative_path, size, mtime_ns) DO UPDATE SET
                remote_path = CASE WHEN excluded.remote_path = '' THEN uploads.remote_path ELSE excluded.remote_path END,
                status = excluded.status,
                error = excluded.error,
                retry_requested = 0,
                started_at = CASE WHEN excluded.status = 'uploading' THEN CURRENT_TIMESTAMP ELSE uploads.started_at END,
                finished_at = CASE
                    WHEN excluded.status = 'uploading' THEN ''
                    WHEN excluded.status = 'failed' THEN CURRENT_TIMESTAMP
                    ELSE uploads.finished_at
                END,
                duration_seconds = CASE
                    WHEN excluded.status = 'uploading' THEN NULL
                    WHEN excluded.status = 'failed' AND uploads.started_at != ''
                        THEN ROUND((julianday(CURRENT_TIMESTAMP) - julianday(uploads.started_at)) * 86400, 1)
                    ELSE uploads.duration_seconds
                END,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                relative_path.as_posix(),
                remote_path,
                fingerprint.size,
                fingerprint.mtime_ns,
                status,
                error,
                status,
                status,
            ),
        )
        self.connection.commit()

    def mark_verified(self, relative_path: Path, fingerprint: Any, remote_path: str, verification: Any) -> None:
        self.connection.execute(
            """
            INSERT INTO uploads(
                relative_path, remote_path, size, mtime_ns, status, verification,
                local_md5, remote_md5, fs_id, error
            ) VALUES (?, ?, ?, ?, 'verified', ?, ?, ?, ?, '')
            ON CONFLICT(relative_path, size, mtime_ns) DO UPDATE SET
                remote_path = excluded.remote_path,
                status = 'verified',
                verification = excluded.verification,
                local_md5 = excluded.local_md5,
                remote_md5 = excluded.remote_md5,
                fs_id = excluded.fs_id,
                error = '',
                retry_requested = 0,
                finished_at = CURRENT_TIMESTAMP,
                duration_seconds = CASE
                    WHEN uploads.started_at = '' THEN NULL
                    ELSE ROUND((julianday(CURRENT_TIMESTAMP) - julianday(uploads.started_at)) * 86400, 1)
                END,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                relative_path.as_posix(),
                remote_path,
                fingerprint.size,
                fingerprint.mtime_ns,
                verification.summary,
                verification.local_md5,
                verification.remote_md5,
                verification.fs_id,
            ),
        )
        self.connection.commit()

    def delete_upload(self, upload_id: int) -> bool:
        cursor = self.connection.execute("UPDATE uploads SET hidden = 1 WHERE id = ?", (upload_id,))
        self.connection.commit()
        return cursor.rowcount == 1

    def mark_staged(self, relative_path: Path, fingerprint: Any, staged_path: Path, cleanup_at: str) -> None:
        self.connection.execute(
            """
            UPDATE uploads SET
                status = 'staged',
                staged_path = ?,
                staged_at = CURRENT_TIMESTAMP,
                cleanup_at = ?,
                error = '',
                updated_at = CURRENT_TIMESTAMP
            WHERE relative_path = ? AND size = ? AND mtime_ns = ?
            """,
            (str(staged_path), cleanup_at, relative_path.as_posix(), fingerprint.size, fingerprint.mtime_ns),
        )
        self.connection.commit()

    def mark_trashed(self, upload_id: int) -> None:
        self.connection.execute(
            """
            UPDATE uploads SET
                status = 'trashed',
                trashed_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (upload_id,),
        )
        self.connection.commit()

    def mark_cleanup_failed(self, upload_id: int, error: str) -> None:
        self.connection.execute(
            "UPDATE uploads SET error = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
            (error, upload_id),
        )
        self.connection.commit()

    def due_staged_uploads(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT * FROM uploads WHERE status = 'staged' AND cleanup_at != '' AND cleanup_at <= CURRENT_TIMESTAMP"
        ).fetchall()
        return [dict(row) for row in rows]

    def request_retry(self, upload_id: int) -> bool:
        cursor = self.connection.execute(
            "UPDATE uploads SET retry_requested = 1, status = 'waiting_retry', updated_at = CURRENT_TIMESTAMP "
            "WHERE id = ? AND hidden = 0 AND status IN ('failed', 'waiting_retry')",
            (upload_id,),
        )
        self.connection.commit()
        return cursor.rowcount == 1

    def list_uploads(self, status: str = "all", limit: int = 200) -> list[dict[str, Any]]:
        params: list[Any] = []
        where = ""
        if status != "all":
            where = "WHERE hidden = 0 AND status = ?"
            params.append(status)
        else:
            where = "WHERE hidden = 0"
        params.append(limit)
        rows = self.connection.execute(
            f"SELECT * FROM uploads {where} ORDER BY updated_at DESC, id DESC LIMIT ?", params
        ).fetchall()
        return [dict(row) for row in rows]

    def summary(self) -> dict[str, Any]:
        counts = {
            row["status"]: row["count"]
            for row in self.connection.execute(
                "SELECT status, COUNT(*) AS count FROM uploads WHERE hidden = 0 GROUP BY status"
            )
        }
        latest = self.connection.execute(
            "SELECT updated_at FROM uploads WHERE hidden = 0 AND status = 'verified' ORDER BY updated_at DESC LIMIT 1"
        ).fetchone()
        return {
            "paused": self.is_paused(),
            "waiting": sum(counts.get(name, 0) for name in ("waiting_stable", "waiting_retry")),
            "uploading": sum(counts.get(name, 0) for name in ("uploading", "verifying")),
            "verified": counts.get("verified", 0) + counts.get("legacy_verified", 0),
            "staged": counts.get("staged", 0),
            "trashed": counts.get("trashed", 0),
            "failed": counts.get("failed", 0),
            "latest_verified_at": latest["updated_at"] if latest else "",
        }

    def _migrate_legacy(self, path: Path) -> None:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return
        for relative_path, fingerprint in payload.items():
            self.connection.execute(
                """
                INSERT OR IGNORE INTO uploads(relative_path, size, mtime_ns, status, verification)
                VALUES (?, ?, ?, 'legacy_verified', '历史记录：路径和大小已校验')
                """,
                (relative_path, fingerprint["size"], fingerprint["mtime_ns"]),
            )
        self.connection.commit()

    def _migrate_columns(self) -> None:
        existing = {row["name"] for row in self.connection.execute("PRAGMA table_info(uploads)")}
        columns = {
            "started_at": "TEXT NOT NULL DEFAULT ''",
            "finished_at": "TEXT NOT NULL DEFAULT ''",
            "duration_seconds": "REAL",
            "hidden": "INTEGER NOT NULL DEFAULT 0",
            "staged_path": "TEXT NOT NULL DEFAULT ''",
            "staged_at": "TEXT NOT NULL DEFAULT ''",
            "cleanup_at": "TEXT NOT NULL DEFAULT ''",
            "trashed_at": "TEXT NOT NULL DEFAULT ''",
        }
        for name, definition in columns.items():
            if name not in existing:
                self.connection.execute(f"ALTER TABLE uploads ADD COLUMN {name} {definition}")
        self.connection.commit()
