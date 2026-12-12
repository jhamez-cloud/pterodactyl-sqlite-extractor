import json
import sqlite3
import time
from types import SimpleNamespace

from app.config import Settings
from app.database import init_web_db, web_db_session
from app.remote_export import (
    EXPORT_PLUGIN_VERSION,
    _read_export_meta,
    export_plugin_status,
    output_filename,
)
from app.sftp_sync import _remote_path_for_export, extract_new_messages


def _export_db(path, cursor=10, rows=None):
    rows = rows or []
    conn = sqlite3.connect(path)
    conn.execute(
        """
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY,
            mid TEXT,
            m TEXT,
            "delete" INTEGER DEFAULT 0,
            createdAt TEXT,
            updatedAt TEXT
        )
        """
    )
    conn.execute("CREATE TABLE export_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.executemany(
        'INSERT INTO messages (id, mid, m, "delete", createdAt, updatedAt) '
        "VALUES (?, ?, ?, 0, ?, ?)",
        rows,
    )
    max_id = max((row[0] for row in rows), default=cursor)
    for key, value in {
        "export_version": "1",
        "request_id": "abc12345",
        "cursor": cursor,
        "max_id": max_id,
        "row_count": len(rows),
        "cursor_reset": "false",
        "source_key": "msgstore.db",
        "created_at": "2026-01-01T00:00:00.000Z",
    }.items():
        conn.execute("INSERT INTO export_meta (key, value) VALUES (?, ?)", (key, str(value)))
    conn.commit()
    conn.close()


def _message_json(mid, text):
    return json.dumps(
        {
            "content": {
                "key": {"id": mid, "remoteJid": "15550001111@s.whatsapp.net", "fromMe": False},
                "message": {"conversation": text},
                "pushName": "Alice",
            }
        }
    )


def test_reads_export_metadata_and_extracts_rows(tmp_path):
    export_path = tmp_path / "export.db"
    web_path = tmp_path / "web.db"
    _export_db(
        export_path,
        cursor=10,
        rows=[
            (11, "m11", _message_json("m11", "Hello"), "2026-01-01 10:00:00 +00:00", None),
            (12, "m12", _message_json("m12", "Again"), "2026-01-01 10:01:00 +00:00", None),
        ],
    )

    meta = _read_export_meta(export_path)
    assert meta["request_id"] == "abc12345"
    assert meta["max_id"] == "12"
    assert meta["row_count"] == "2"
    assert meta["cursor_reset"] == "false"
    assert meta["source_key"] == "msgstore.db"

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        added, cursor = extract_new_messages(web, 10, export_path)

    assert added == 2
    assert cursor == 12


def test_export_filename_is_derived_from_request_id():
    assert output_filename("deadbeef") == "wa_export_deadbeef.db"
    assert _remote_path_for_export("/home/container/levanter/msgstore.db") == (
        "/levanter/msgstore.db"
    )


class _RemoteFile:
    def __init__(self, payload):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def read(self):
        return self.payload


class _StatusSFTP:
    def __init__(self, payload, mtime):
        self.payload = payload
        self.mtime = mtime

    def stat(self, path):
        return SimpleNamespace(st_mtime=self.mtime)

    def open(self, path, mode):
        return _RemoteFile(json.dumps(self.payload).encode())


def test_export_plugin_status_requires_current_version_and_heartbeat():
    now = time.time()
    payload = {
        "plugin_version": EXPORT_PLUGIN_VERSION,
        "state": "ready",
        "pid": 123,
    }

    assert export_plugin_status(_StatusSFTP(payload, now)) == payload
    assert export_plugin_status(_StatusSFTP({**payload, "plugin_version": 999}, now)) is None
    assert export_plugin_status(_StatusSFTP(payload, now - 10_000)) is None


def test_ptero_and_export_settings_normalize():
    settings = Settings(
        _env_file=None,
        ptero_panel_url="https://panel.example.com///",
        export_plugin_dir="levanter/plugins/",
        export_temp_dir="//levanter/temp/",
    )

    assert settings.ptero_panel_url == "https://panel.example.com"
    assert settings.export_plugin_dir == "/levanter/plugins"
    assert settings.export_temp_dir == "/levanter/temp"
