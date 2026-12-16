from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

import paramiko

from app.config import settings

logger = logging.getLogger(__name__)

EXPORT_PLUGIN_VERSION = 5
EXPORT_PLUGIN_FILENAME = "zz-wa-export.js"
REQUEST_FILENAME = "wa_export_request.json"
STATUS_FILENAME = "wa_export_worker.json"
ERROR_FILENAME = "wa_export_error.json"


class RemoteExportError(RuntimeError):
    pass


class RemoteExportTimeout(RemoteExportError):
    pass


@dataclass(frozen=True)
class ExportResult:
    request_id: str
    local_path: Path
    source_key: str
    source_path: str
    source_schema: str
    cursor: int
    cursor_reset: bool
    source_max_id: int
    max_id: int
    row_count: int
    size_bytes: int
    created_at: str
    session_filter: str = ""
    alias_count: int = 0


def _remote_path(directory: str, filename: str) -> str:
    return f"{directory.rstrip('/')}/{filename}"


def plugin_path() -> str:
    return _remote_path(settings.export_plugin_dir, EXPORT_PLUGIN_FILENAME)


def request_path() -> str:
    return _remote_path(settings.export_temp_dir, REQUEST_FILENAME)


def status_path() -> str:
    return _remote_path(settings.export_temp_dir, STATUS_FILENAME)


def error_path() -> str:
    return _remote_path(settings.export_temp_dir, ERROR_FILENAME)


def output_filename(request_id: str) -> str:
    return f"wa_export_{request_id}.db"


def output_path(request_id: str) -> str:
    return _remote_path(settings.export_temp_dir, output_filename(request_id))


def _safe_remove(sftp: paramiko.SFTPClient, path: str) -> None:
    with suppress(FileNotFoundError):
        sftp.remove(path)


def read_remote_json(sftp: paramiko.SFTPClient, path: str) -> dict | None:
    try:
        with sftp.open(path, "rb") as remote:
            raw = remote.read()
    except FileNotFoundError:
        return None

    if not raw:
        return None
    try:
        value = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        logger.warning("Remote JSON file is malformed: %s", path)
        return None
    return value if isinstance(value, dict) else None


def write_remote_json(sftp: paramiko.SFTPClient, path: str, value: dict) -> None:
    temporary = f"{path}.{uuid4().hex}.tmp"
    try:
        with sftp.open(temporary, "wb") as remote:
            remote.write(json.dumps(value, separators=(",", ":")).encode("utf-8"))
        _safe_remove(sftp, path)
        sftp.rename(temporary, path)
    finally:
        _safe_remove(sftp, temporary)


def ensure_export_plugin(sftp: paramiko.SFTPClient) -> bool:
    local_path = Path(__file__).resolve().parent / "remote" / EXPORT_PLUGIN_FILENAME
    content = local_path.read_bytes()
    remote_path = plugin_path()

    try:
        with sftp.open(remote_path, "rb") as remote:
            if remote.read() == content:
                return False
    except FileNotFoundError:
        pass

    temporary = f"{remote_path}.{uuid4().hex}.upload"
    try:
        with sftp.open(temporary, "wb") as remote:
            remote.write(content)
        _safe_remove(sftp, remote_path)
        sftp.rename(temporary, remote_path)
    finally:
        _safe_remove(sftp, temporary)

    logger.info("Uploaded incremental export plugin to %s", remote_path)
    return True


def export_plugin_status(sftp: paramiko.SFTPClient) -> dict | None:
    try:
        stat = sftp.stat(status_path())
    except FileNotFoundError:
        return None

    age = time.time() - float(getattr(stat, "st_mtime", 0))
    if age > settings.export_plugin_stale_seconds:
        return None

    status = read_remote_json(sftp, status_path())
    if not status:
        return None
    if int(status.get("plugin_version", -1)) != EXPORT_PLUGIN_VERSION:
        return None
    if status.get("state") not in {"ready", "processing"}:
        return None
    return status


def request_export(
    sftp: paramiko.SFTPClient,
    cursor: int,
    session: str | None = None,
) -> str:
    request_id = uuid4().hex
    _safe_remove(sftp, error_path())
    payload = {
        "format": 1,
        "request_id": request_id,
        "cursor": max(0, int(cursor)),
        "output": output_filename(request_id),
        "created_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
    }
    if session:
        payload["session"] = session
    write_remote_json(sftp, request_path(), payload)
    return request_id


def _read_export_meta(path: Path) -> dict[str, str]:
    uri = f"file:{quote(str(path.resolve()), safe='/')}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=30)
    try:
        check = conn.execute("PRAGMA quick_check").fetchall()
        if not check or any(str(row[0]).lower() != "ok" for row in check):
            raise RemoteExportError("Downloaded export failed SQLite quick_check")
        rows = conn.execute("SELECT key, value FROM export_meta").fetchall()
    finally:
        conn.close()
    return {str(key): str(value) for key, value in rows}


def wait_for_export(
    sftp: paramiko.SFTPClient,
    request_id: str,
    local_path: Path,
    timeout_seconds: int | None = None,
    poll_seconds: float | None = None,
) -> ExportResult:
    remote_output = output_path(request_id)
    deadline = time.monotonic() + (timeout_seconds or settings.export_timeout_seconds)
    poll = poll_seconds or settings.export_poll_seconds
    local_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(f"{local_path}.download")
    temporary.unlink(missing_ok=True)

    try:
        while time.monotonic() < deadline:
            error = read_remote_json(sftp, error_path())
            if error and error.get("request_id") == request_id:
                raise RemoteExportError(
                    f"Remote export failed: {error.get('error') or 'unknown error'}"
                )

            try:
                stat = sftp.stat(remote_output)
            except FileNotFoundError:
                stat = None

            if stat is not None and getattr(stat, "st_size", 0) > 0:
                try:
                    sftp.get(remote_output, str(temporary))
                except FileNotFoundError:
                    time.sleep(poll)
                    continue
                os.replace(temporary, local_path)
                meta = _read_export_meta(local_path)
                if meta.get("request_id") != request_id:
                    local_path.unlink(missing_ok=True)
                    raise RemoteExportError("Remote export metadata did not match the request")
                return ExportResult(
                    request_id=request_id,
                    local_path=local_path,
                    source_key=meta.get("source_key", ""),
                    source_path=meta.get("source_path", ""),
                    source_schema=meta.get("source_schema", ""),
                    cursor=int(meta.get("cursor", 0)),
                    cursor_reset=meta.get("cursor_reset", "false").lower() == "true",
                    source_max_id=int(meta.get("source_max_id", 0)),
                    max_id=int(meta.get("max_id", 0)),
                    row_count=int(meta.get("row_count", 0)),
                    size_bytes=int(getattr(stat, "st_size", 0)),
                    created_at=meta.get("created_at", ""),
                    session_filter=meta.get("session_filter", ""),
                    alias_count=int(meta.get("alias_count", 0) or 0),
                )

            time.sleep(poll)
    finally:
        temporary.unlink(missing_ok=True)

    raise RemoteExportTimeout(
        f"Remote export did not finish within {timeout_seconds or settings.export_timeout_seconds}s"
    )


def cleanup_export(sftp: paramiko.SFTPClient, request_id: str) -> None:
    _safe_remove(sftp, request_path())
    _safe_remove(sftp, output_path(request_id))
    _safe_remove(sftp, error_path())
