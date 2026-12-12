import json
import sqlite3

from app.database import init_web_db, web_db_session
from app.sftp_sync import extract_new_messages


def _create_raw_db(path):
    conn = sqlite3.connect(path)
    conn.execute(
        """
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mid TEXT,
            m TEXT,
            "delete" INTEGER DEFAULT 0,
            createdAt TEXT,
            updatedAt TEXT
        )
        """
    )
    conn.commit()
    return conn


def _insert(conn, mid, remote_jid, text, *, from_me=False, alt_jid=None, created_at=None):
    key = {"id": mid, "remoteJid": remote_jid, "fromMe": from_me}
    if alt_jid:
        key["remoteJidAlt"] = alt_jid
    data = {
        "content": {
            "key": key,
            "message": {"conversation": text},
            "pushName": "Alice" if not from_me else "Me",
        }
    }
    conn.execute(
        "INSERT INTO messages (mid, m, createdAt) VALUES (?, ?, ?)",
        (mid, json.dumps(data), created_at or "2025-01-01 10:00:00 +00:00"),
    )


def test_extracts_only_individual_chats_and_advances_cursor(tmp_path, monkeypatch):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"
    monkeypatch.setattr("app.sftp_sync.settings.raw_db_path", raw_path)

    raw = _create_raw_db(raw_path)
    _insert(raw, "one", "15550001111@s.whatsapp.net", "Hi")
    _insert(raw, "group", "1203630@g.us", "Group message")
    _insert(raw, "status", "status@broadcast", "Status")
    _insert(
        raw,
        "lid",
        "998877665544@lid",
        "LID message",
        alt_jid="15550002222@s.whatsapp.net",
    )
    raw.commit()

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        added, cursor = extract_new_messages(web, 0, raw_path)

    assert added == 2
    assert cursor == 4

    with web_db_session(web_path) as web:
        chats = web.execute(
            "SELECT jid, display_name, last_message FROM chats ORDER BY jid"
        ).fetchall()
        messages = web.execute("SELECT id, chat_jid FROM messages ORDER BY id").fetchall()

    assert [row["jid"] for row in chats] == [
        "15550001111@s.whatsapp.net",
        "15550002222@s.whatsapp.net",
    ]
    assert [row["id"] for row in messages] == ["lid", "one"]

    with web_db_session(web_path) as web:
        added_again, cursor_again = extract_new_messages(web, cursor, raw_path)
    assert added_again == 0
    assert cursor_again == cursor


def test_cursor_advances_past_deleted_rows(tmp_path):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"

    raw = _create_raw_db(raw_path)
    _insert(raw, "deleted", "15550001111@s.whatsapp.net", "Gone")
    raw.execute('UPDATE messages SET "delete" = 1 WHERE mid = ?', ("deleted",))
    raw.commit()

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        added, cursor = extract_new_messages(web, 0, raw_path)

    assert added == 0
    assert cursor == 1


def test_rename_survives_later_sync_and_new_message_updates_preview(tmp_path, monkeypatch):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"
    import app.sftp_sync as sync_module

    monkeypatch.setattr(sync_module.settings, "raw_db_path", raw_path)
    raw = _create_raw_db(raw_path)
    _insert(raw, "first", "15550001111@s.whatsapp.net", "First")
    raw.commit()

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        _, cursor = extract_new_messages(web, 0, raw_path)
        web.execute(
            "UPDATE chats SET display_name = 'My Contact', is_renamed = 1 WHERE jid = ?",
            ("15550001111@s.whatsapp.net",),
        )

    _insert(
        raw,
        "second",
        "15550001111@s.whatsapp.net",
        "Second",
        created_at="2025-01-01 11:00:00 +00:00",
    )
    raw.commit()

    with web_db_session(web_path) as web:
        added, _ = extract_new_messages(web, cursor, raw_path)
        chat = web.execute(
            "SELECT display_name, last_message FROM chats WHERE jid = ?",
            ("15550001111@s.whatsapp.net",),
        ).fetchone()

    assert added == 1
    assert chat["display_name"] == "My Contact"
    assert chat["last_message"] == "Second"


def test_group_filter_fingerprint_is_stable(tmp_path):
    from app.sftp_sync import _snapshot_fingerprint

    class Stat:
        st_mtime = 123.5
        st_size = 42

    class FakeSFTP:
        def stat(self, path):
            if path.endswith("-wal") or path.endswith("-shm"):
                raise FileNotFoundError(path)
            return Stat()

    first = _snapshot_fingerprint(FakeSFTP(), "/database.db")
    second = _snapshot_fingerprint(FakeSFTP(), "/database.db")

    assert first == second
    assert '"size":42' in first
