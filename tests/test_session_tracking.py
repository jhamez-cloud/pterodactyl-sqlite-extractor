import json
import sqlite3
from types import SimpleNamespace

import pytest

from app import sftp_sync
from app.database import init_web_db, web_db_session
from app.remote_export import ExportResult, RemoteExportError
from app.sftp_sync import _get_sync_state, _run_incremental_export, run_sync_job


def _message_json(mid, text):
    return json.dumps(
        {
            "content": {
                "key": {
                    "id": mid,
                    "remoteJid": "23350001111@s.whatsapp.net",
                    "fromMe": False,
                },
                "message": {"conversation": text},
                "pushName": "Alice",
            }
        }
    )


def _write_export_db(path, rows):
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
    conn.executemany(
        'INSERT INTO messages (id, mid, m, "delete", createdAt, updatedAt) '
        "VALUES (?, ?, ?, 0, ?, ?)",
        [(row_id, mid, payload, ts, ts) for row_id, mid, payload, ts in rows],
    )
    conn.execute(
        "CREATE TABLE contact_aliases (lid_jid TEXT PRIMARY KEY, phone_jid TEXT NOT NULL)"
    )
    conn.commit()
    conn.close()


class _FakeSFTP:
    def stat(self, path):
        return SimpleNamespace(st_mtime=123.0, st_size=4096)


def _install_export_mocks(monkeypatch, exported_rows, *, max_id, session_filter="1"):
    calls = {"request": None, "cleanup": 0}

    def fake_request_export(sftp, cursor, session=None):
        calls["request"] = (cursor, session)
        return "req12345"

    def fake_wait_for_export(sftp, request_id, local_path):
        _write_export_db(local_path, exported_rows)
        return ExportResult(
            request_id=request_id,
            local_path=local_path,
            source_key="msgstore.db",
            source_path="/home/container/levanter/msgstore.db",
            source_schema="msgstore",
            cursor=0,
            cursor_reset=False,
            source_max_id=max_id,
            max_id=max_id,
            row_count=len(exported_rows),
            size_bytes=16384,
            created_at="2026-12-16T00:00:00.000Z",
            session_filter=session_filter,
            alias_count=2,
        )

    def fake_cleanup(sftp, request_id):
        calls["cleanup"] += 1

    monkeypatch.setattr(sftp_sync, "ensure_export_plugin", lambda sftp: False)
    monkeypatch.setattr(
        sftp_sync,
        "export_plugin_status",
        lambda sftp: {"source_key": "msgstore.db", "plugin_version": 5, "state": "ready"},
    )
    monkeypatch.setattr(sftp_sync, "request_export", fake_request_export)
    monkeypatch.setattr(sftp_sync, "wait_for_export", fake_wait_for_export)
    monkeypatch.setattr(sftp_sync, "cleanup_export", fake_cleanup)
    return calls


def test_session_change_resets_cursor_once_and_persists_tracked_session(tmp_path, monkeypatch):
    web_path = tmp_path / "web_chats.db"
    monkeypatch.setattr(sftp_sync.settings, "web_db_path", web_path)
    monkeypatch.setattr(sftp_sync.settings, "raw_db_path", tmp_path / "raw_bot.db")
    monkeypatch.setattr(sftp_sync.settings, "track_session", "1")
    monkeypatch.setattr(sftp_sync.settings, "export_enabled", True)

    init_web_db(web_path)
    with web_db_session(web_path) as conn:
        conn.execute(
            """
            UPDATE sync_state
            SET last_raw_id = 50,
                last_raw_source = 'msgstore.db',
                last_tracked_session = '0'
            WHERE id = 1
            """
        )

    rows = [
        (
            40,
            "old-row",
            _message_json("old-row", "Included after reset"),
            "2026-12-16 10:00:00 +00:00",
        ),
        (60, "new-row", _message_json("new-row", "Latest"), "2026-12-16 11:00:00 +00:00"),
    ]
    calls = _install_export_mocks(monkeypatch, rows, max_id=60)

    state = _get_sync_state()
    result = _run_incremental_export(_FakeSFTP(), state, int(state["last_raw_id"]))

    assert calls["request"] == (0, "1")
    assert result["session_changed"] is True
    assert result["new_messages"] == 2
    assert result["tracked_session"] == "1"
    assert calls["cleanup"] == 1

    with web_db_session(web_path) as conn:
        sync_state = dict(
            conn.execute(
                "SELECT last_raw_id, last_raw_source, last_tracked_session "
                "FROM sync_state WHERE id = 1"
            ).fetchone()
        )
        message_ids = {
            row["id"] for row in conn.execute("SELECT id FROM messages").fetchall()
        }

    assert sync_state == {
        "last_raw_id": 60,
        "last_raw_source": "msgstore.db",
        "last_tracked_session": "1",
    }
    assert message_ids == {"old-row", "new-row"}


def test_same_session_uses_incremental_cursor(tmp_path, monkeypatch):
    web_path = tmp_path / "web_chats.db"
    monkeypatch.setattr(sftp_sync.settings, "web_db_path", web_path)
    monkeypatch.setattr(sftp_sync.settings, "raw_db_path", tmp_path / "raw_bot.db")
    monkeypatch.setattr(sftp_sync.settings, "track_session", "1")
    monkeypatch.setattr(sftp_sync.settings, "export_enabled", True)

    init_web_db(web_path)
    with web_db_session(web_path) as conn:
        conn.execute(
            """
            UPDATE sync_state
            SET last_raw_id = 60,
                last_raw_source = 'msgstore.db',
                last_tracked_session = '1'
            WHERE id = 1
            """
        )

    calls = _install_export_mocks(monkeypatch, [], max_id=60)

    state = _get_sync_state()
    result = _run_incremental_export(_FakeSFTP(), state, int(state["last_raw_id"]))

    assert calls["request"] == (60, "1")
    assert result["session_changed"] is False
    assert result["cursor_reset"] is False
    assert result["new_messages"] == 0


def test_export_session_mismatch_is_rejected(tmp_path, monkeypatch):
    web_path = tmp_path / "web_chats.db"
    monkeypatch.setattr(sftp_sync.settings, "web_db_path", web_path)
    monkeypatch.setattr(sftp_sync.settings, "raw_db_path", tmp_path / "raw_bot.db")
    monkeypatch.setattr(sftp_sync.settings, "track_session", "1")
    monkeypatch.setattr(sftp_sync.settings, "export_enabled", True)

    init_web_db(web_path)
    _install_export_mocks(monkeypatch, [], max_id=60, session_filter="0")

    state = _get_sync_state()
    with pytest.raises(RemoteExportError, match="session filter"):
        _run_incremental_export(_FakeSFTP(), state, 0)


def test_tracked_session_never_falls_back_to_full_snapshot(tmp_path, monkeypatch):
    web_path = tmp_path / "web_chats.db"
    monkeypatch.setattr(sftp_sync.settings, "web_db_path", web_path)
    monkeypatch.setattr(sftp_sync.settings, "raw_db_path", tmp_path / "raw_bot.db")
    monkeypatch.setattr(sftp_sync.settings, "track_session", "1")
    monkeypatch.setattr(sftp_sync.settings, "export_enabled", True)
    monkeypatch.setattr(sftp_sync, "_open_sftp", lambda: (None, _FakeSFTP()))
    monkeypatch.setattr(sftp_sync, "_run_incremental_export", lambda *args: None)

    def fail_download(*args, **kwargs):
        raise AssertionError("full snapshot fallback must not run for a tracked session")

    monkeypatch.setattr(sftp_sync, "_download_snapshot", fail_download)

    with pytest.raises(RuntimeError, match="incremental export worker"):
        run_sync_job()

    assert sftp_sync.sync_is_running() is False
