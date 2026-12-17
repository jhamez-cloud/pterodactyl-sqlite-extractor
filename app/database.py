from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from app.config import settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS sync_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_remote_mtime REAL DEFAULT 0,
    last_raw_id INTEGER DEFAULT 0,
    last_raw_source TEXT,
    last_tracked_session TEXT,
    last_source_fingerprint TEXT,
    last_sync_mode TEXT,
    last_download_bytes INTEGER NOT NULL DEFAULT 0,
    last_sync_status TEXT DEFAULT 'never',
    last_error TEXT,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

INSERT OR IGNORE INTO sync_state (id, last_remote_mtime, last_raw_id)
VALUES (1, 0, 0);

CREATE TABLE IF NOT EXISTS chats (
    jid TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    phone_number TEXT NOT NULL,
    last_message TEXT,
    last_timestamp TEXT NOT NULL,
    is_renamed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    chat_jid TEXT NOT NULL,
    from_me INTEGER NOT NULL CHECK (from_me IN (0, 1)),
    content TEXT NOT NULL,
    msg_type TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (chat_jid) REFERENCES chats(jid) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_messages_chat_ts
    ON messages(chat_jid, timestamp ASC);
CREATE INDEX IF NOT EXISTS idx_chats_last_ts
    ON chats(last_timestamp DESC);
"""


def get_web_db(path: Path | None = None) -> sqlite3.Connection:
    db_path = path or settings.web_db_path
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(db_path), timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


@contextmanager
def web_db_session(path: Path | None = None) -> Iterator[sqlite3.Connection]:
    conn = get_web_db(path)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _add_missing_columns(conn: sqlite3.Connection) -> None:
    migrations = {
        "sync_state": {
            "last_raw_source": "TEXT",
            "last_tracked_session": "TEXT",
            "last_source_fingerprint": "TEXT",
            "last_sync_mode": "TEXT",
            "last_download_bytes": "INTEGER NOT NULL DEFAULT 0",
            "last_error": "TEXT",
        },
        "chats": {
            "is_renamed": "INTEGER NOT NULL DEFAULT 0",
        },
        "messages": {
            "is_deleted": "INTEGER NOT NULL DEFAULT 0",
        },
    }

    for table, columns in migrations.items():
        existing = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
        for name, definition in columns.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")


def init_web_db(path: Path | None = None) -> None:
    with web_db_session(path) as conn:
        conn.executescript(SCHEMA)
        _add_missing_columns(conn)
