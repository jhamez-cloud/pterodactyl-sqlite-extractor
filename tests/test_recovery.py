import shutil
import sqlite3
from types import SimpleNamespace

import pytest

from app.sftp_sync import _download_remote_file, _prepare_snapshot, _sqlite_is_healthy


def _create_db(path):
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
    for index in range(5):
        conn.execute(
            "INSERT INTO messages (mid, m, createdAt, updatedAt) VALUES (?, ?, ?, ?)",
            (f"mid-{index}", "{}", "2025-01-01 10:00:00 +00:00", "2025-01-01 10:00:00 +00:00"),
        )
    conn.commit()
    conn.close()


def test_healthy_sqlite_snapshot_is_detected(tmp_path):
    path = tmp_path / "healthy.db"
    _create_db(path)

    assert _sqlite_is_healthy(path) is True
    assert _prepare_snapshot(path) is False


@pytest.mark.skipif(shutil.which("sqlite3") is None, reason="sqlite3 CLI is required")
def test_torn_snapshot_is_recovered_with_all_rows(tmp_path):
    path = tmp_path / "torn.db"
    _create_db(path)

    with path.open("r+b") as file:
        file.seek(28)
        file.write((1).to_bytes(4, "big"))

    assert _sqlite_is_healthy(path) is False
    assert _prepare_snapshot(path) is True
    assert _sqlite_is_healthy(path) is True

    conn = sqlite3.connect(path)
    try:
        count = conn.execute("SELECT count(*) FROM messages").fetchone()[0]
    finally:
        conn.close()

    assert count == 5


def test_download_catches_bytes_added_during_transfer(tmp_path):
    class FakeFile:
        def __init__(self, data):
            self.data = data
            self.position = 0

        def prefetch(self, file_size, max_concurrent_requests=None):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def seek(self, position):
            self.position = position

        def read(self, size):
            chunk = self.data[self.position : self.position + size]
            self.position += len(chunk)
            return chunk

    class FakeSFTP:
        def __init__(self):
            self.data = b"abcdefghij"
            self.sizes = iter([8, 10, 10])

        def stat(self, path):
            return SimpleNamespace(st_size=next(self.sizes))

        def open(self, path, mode):
            return FakeFile(self.data)

    local_path = tmp_path / "partial.db"

    _download_remote_file(FakeSFTP(), "/database.db", local_path)

    assert local_path.read_bytes() == b"abcdefghij"
