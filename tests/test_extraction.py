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


def _insert(
    conn,
    mid,
    remote_jid,
    text,
    *,
    from_me=False,
    alt_jid=None,
    created_at=None,
    deleted=False,
):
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
        'INSERT INTO messages (mid, m, "delete", createdAt) VALUES (?, ?, ?, ?)',
        (mid, json.dumps(data), 1 if deleted else 0, created_at or "2025-01-01 10:00:00 +00:00"),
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


def test_deleted_rows_are_imported_with_deleted_flag(tmp_path):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"

    raw = _create_raw_db(raw_path)
    _insert(raw, "deleted", "15550001111@s.whatsapp.net", "Gone", deleted=True)
    raw.commit()

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        added, cursor = extract_new_messages(web, 0, raw_path)
        message = web.execute(
            "SELECT content, is_deleted FROM messages WHERE id = ?",
            ("deleted",),
        ).fetchone()

    assert added == 1
    assert cursor == 1
    assert message["content"] == "Gone"
    assert message["is_deleted"] == 1


def test_existing_message_is_marked_deleted_when_reexported(tmp_path):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"

    raw = _create_raw_db(raw_path)
    _insert(raw, "later", "15550001111@s.whatsapp.net", "Delete me later")
    raw.commit()

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        added, cursor = extract_new_messages(web, 0, raw_path)

    assert added == 1
    raw.execute('UPDATE messages SET "delete" = 1 WHERE mid = ?', ("later",))
    raw.commit()

    with web_db_session(web_path) as web:
        added_again, cursor_again = extract_new_messages(web, cursor, raw_path)
        message = web.execute(
            "SELECT content, is_deleted FROM messages WHERE id = ?",
            ("later",),
        ).fetchone()

    assert added_again == 0
    assert cursor_again == cursor
    assert message["content"] == "Delete me later"
    assert message["is_deleted"] == 1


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


def _add_alias(conn, lid_jid, phone_jid):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS contact_aliases "
        "(lid_jid TEXT PRIMARY KEY, phone_jid TEXT NOT NULL)"
    )
    conn.execute(
        "INSERT OR REPLACE INTO contact_aliases (lid_jid, phone_jid) VALUES (?, ?)",
        (lid_jid, phone_jid),
    )


def test_lid_alias_combines_received_and_sent_messages_into_one_chat(tmp_path):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"

    raw = _create_raw_db(raw_path)
    _add_alias(raw, "104685566439636@lid", "233552274948@s.whatsapp.net")
    _insert(raw, "from-him", "104685566439636@lid", "Hey there")
    _insert(
        raw,
        "from-me",
        "104685566439636@lid",
        "Reply from me",
        from_me=True,
        alt_jid="233552274948@s.whatsapp.net",
    )
    raw.commit()

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        added, _ = extract_new_messages(web, 0, raw_path)
        chats = web.execute(
            "SELECT jid, display_name, phone_number FROM chats ORDER BY jid"
        ).fetchall()
        messages = web.execute(
            "SELECT id, chat_jid, from_me FROM messages ORDER BY id"
        ).fetchall()

    assert added == 2
    assert [dict(row) for row in chats] == [
        {
            "jid": "233552274948@s.whatsapp.net",
            "display_name": "Alice",
            "phone_number": "233552274948",
        }
    ]
    assert {row["chat_jid"] for row in messages} == {"233552274948@s.whatsapp.net"}
    assert {row["from_me"] for row in messages} == {0, 1}


def test_alias_merge_combines_existing_split_chats_and_preserves_rename(tmp_path):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        web.execute(
            "INSERT INTO chats (jid, display_name, phone_number, last_message, "
            "last_timestamp, is_renamed) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "104685566439636@lid",
                "Wisdom_Eli",
                "104685566439636",
                "From him",
                "2026-12-14T00:27:17.000Z",
                0,
            ),
        )
        web.execute(
            "INSERT INTO chats (jid, display_name, phone_number, last_message, "
            "last_timestamp, is_renamed) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "233552274948@s.whatsapp.net",
                "Bestie",
                "233552274948",
                "From me",
                "2026-12-14T11:58:51.000Z",
                1,
            ),
        )
        web.execute(
            "INSERT INTO messages (id, chat_jid, from_me, content, msg_type, timestamp) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("old-lid", "104685566439636@lid", 0, "From him", "text", "2026-12-14T00:27:17.000Z"),
        )
        web.execute(
            "INSERT INTO messages (id, chat_jid, from_me, content, msg_type, timestamp) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                "old-phone",
                "233552274948@s.whatsapp.net",
                1,
                "From me",
                "text",
                "2026-12-14T11:58:51.000Z",
            ),
        )

    raw = _create_raw_db(raw_path)
    _add_alias(raw, "104685566439636@lid", "233552274948@s.whatsapp.net")
    _insert(
        raw,
        "new-from-him",
        "104685566439636@lid",
        "New message",
        created_at="2026-12-15 09:00:00 +00:00",
    )
    raw.commit()

    with web_db_session(web_path) as web:
        _, _ = extract_new_messages(web, 0, raw_path)
        chats = web.execute(
            "SELECT jid, display_name, phone_number, last_message, last_timestamp, "
            "is_renamed FROM chats"
        ).fetchall()
        messages = web.execute(
            "SELECT id, chat_jid FROM messages ORDER BY id"
        ).fetchall()

    assert len(chats) == 1
    chat = dict(chats[0])
    assert chat["jid"] == "233552274948@s.whatsapp.net"
    assert chat["display_name"] == "Bestie"
    assert chat["phone_number"] == "233552274948"
    assert chat["is_renamed"] == 1
    assert chat["last_message"] == "New message"
    assert chat["last_timestamp"] == "2026-12-15T09:00:00.000Z"
    assert {row["chat_jid"] for row in messages} == {"233552274948@s.whatsapp.net"}
    assert {row["id"] for row in messages} == {"old-lid", "old-phone", "new-from-him"}


def test_alias_renames_lid_only_chat_to_phone_jid(tmp_path):
    raw_path = tmp_path / "raw_bot.db"
    web_path = tmp_path / "web_chats.db"

    init_web_db(web_path)
    with web_db_session(web_path) as web:
        web.execute(
            "INSERT INTO chats (jid, display_name, phone_number, last_message, "
            "last_timestamp, is_renamed) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "104685566439636@lid",
                "Wisdom_Eli",
                "104685566439636",
                "Old",
                "2026-12-14T00:27:17.000Z",
                0,
            ),
        )
        web.execute(
            "INSERT INTO messages (id, chat_jid, from_me, content, msg_type, timestamp) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("old-lid", "104685566439636@lid", 0, "Old", "text", "2026-12-14T00:27:17.000Z"),
        )

    raw = _create_raw_db(raw_path)
    _add_alias(raw, "104685566439636@lid", "233552274948@s.whatsapp.net")
    raw.commit()

    with web_db_session(web_path) as web:
        extract_new_messages(web, 0, raw_path)
        chat = web.execute("SELECT * FROM chats").fetchone()
        message = web.execute("SELECT chat_jid FROM messages WHERE id = 'old-lid'").fetchone()

    assert chat["jid"] == "233552274948@s.whatsapp.net"
    assert chat["phone_number"] == "233552274948"
    assert chat["display_name"] == "Wisdom_Eli"
    assert message["chat_jid"] == "233552274948@s.whatsapp.net"
