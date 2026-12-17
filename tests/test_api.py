from fastapi.testclient import TestClient

from app.config import settings
from app.main import app


def test_api_lists_chats_and_messages(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "web_db_path", tmp_path / "web_chats.db")

    with TestClient(app) as client:
        import sqlite3

        conn = sqlite3.connect(settings.web_db_path)
        conn.execute(
            """
            INSERT INTO chats (jid, display_name, phone_number, last_message, last_timestamp)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                "15550001111@s.whatsapp.net",
                "Alice",
                "15550001111",
                "Latest",
                "2025-01-01T12:00:00.000Z",
            ),
        )
        conn.executemany(
            """
            INSERT INTO messages
                (id, chat_jid, from_me, content, msg_type, timestamp, is_deleted)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "m1",
                    "15550001111@s.whatsapp.net",
                    0,
                    "Hi",
                    "text",
                    "2025-01-01T11:00:00.000Z",
                    0,
                ),
                (
                    "m2",
                    "15550001111@s.whatsapp.net",
                    1,
                    "Latest",
                    "text",
                    "2025-01-01T12:00:00.000Z",
                    1,
                ),
            ],
        )
        conn.commit()
        conn.close()

        chats = client.get("/api/chats", params={"search": "Ali"})
        assert chats.status_code == 200
        assert chats.json()[0]["display_name"] == "Alice"

        messages = client.get("/api/chats/15550001111@s.whatsapp.net/messages")
        assert messages.status_code == 200
        body = messages.json()
        assert [message["id"] for message in body["messages"]] == ["m1", "m2"]
        assert [message["is_deleted"] for message in body["messages"]] == [0, 1]
        assert len(body["grouped"]["sent_by_me"]) == 1

        renamed = client.patch(
            "/api/chats/15550001111@s.whatsapp.net",
            json={"display_name": "Alice Smith"},
        )
        assert renamed.status_code == 200
        assert renamed.json()["is_renamed"] == 1

        status = client.get("/api/sync/status")
        assert status.status_code == 200
        assert "is_syncing" in status.json()
