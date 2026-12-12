from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import paramiko

from app.config import settings
from app.database import init_web_db, web_db_session

logger = logging.getLogger(__name__)

_SYNC_LOCK = threading.Lock()

_GROUP_SUFFIXES = ("@g.us", "@broadcast", "@newsletter")
_MESSAGE_WRAPPERS = (
    "ephemeralMessage",
    "viewOnceMessage",
    "viewOnceMessageV2",
    "viewOnceMessageV2Extension",
    "documentWithCaptionMessage",
    "editedMessage",
    "deviceSentMessage",
)


def sync_is_running() -> bool:
    return _SYNC_LOCK.locked()


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    if isinstance(value, dict):
        low = _as_int(value.get("low"))
        high = _as_int(value.get("high"))
        if low is not None and high is not None:
            return (high << 32) + low
    return None


def _normalize_jid(jid: Any) -> str:
    if not isinstance(jid, str):
        return ""
    jid = jid.strip()
    if not jid:
        return ""
    if "@" not in jid:
        return jid
    local, server = jid.rsplit("@", 1)
    return f"{local.split(':', 1)[0]}@{server}"


def _is_phone_jid(jid: str) -> bool:
    return jid.endswith("@s.whatsapp.net") or jid.endswith("@c.us")


def _unwrap_message(message: dict[str, Any]) -> dict[str, Any]:
    current = message
    for _ in range(5):
        wrapped = None
        for wrapper in _MESSAGE_WRAPPERS:
            candidate = current.get(wrapper)
            if isinstance(candidate, dict):
                wrapped = candidate.get("message", candidate)
                break
        if not isinstance(wrapped, dict) or not wrapped:
            break
        current = wrapped
    return current


def _extract_content(message: dict[str, Any]) -> tuple[str, str] | None:
    message = _unwrap_message(message)

    text = message.get("conversation")
    if isinstance(text, str):
        return text, "text"

    extended = _as_dict(message.get("extendedTextMessage"))
    if extended:
        return str(extended.get("text") or ""), "text"

    for type_name, message_type, label in (
        ("imageMessage", "image", "Image"),
        ("videoMessage", "video", "Video"),
        ("ptvMessage", "video", "Video"),
    ):
        media = _as_dict(message.get(type_name))
        if media:
            caption = str(media.get("caption") or "").strip()
            return f"[{label}] {caption}".strip(), message_type

    document = _as_dict(message.get("documentMessage"))
    if document:
        filename = document.get("fileName") or document.get("title") or "Document"
        return f"[Document] {filename}", "document"

    if _as_dict(message.get("audioMessage")):
        return "[Audio]", "audio"
    if _as_dict(message.get("stickerMessage")):
        return "[Sticker]", "sticker"

    contact = _as_dict(message.get("contactMessage"))
    if contact:
        name = contact.get("displayName") or "Contact"
        return f"[Contact] {name}", "contact"

    contacts = _as_dict(message.get("contactsArrayMessage"))
    if contacts:
        return f"[Contacts] {contacts.get('displayName') or 'Contacts'}", "contact"

    location = _as_dict(message.get("locationMessage"))
    if location:
        name = location.get("name") or "Location"
        return f"[Location] {name}", "location"

    live_location = _as_dict(message.get("liveLocationMessage"))
    if live_location:
        return "[Live location]", "location"

    for poll_key in ("pollCreationMessage", "pollCreationMessageV2", "pollCreationMessageV3"):
        poll = _as_dict(message.get(poll_key))
        if poll:
            return f"[Poll] {poll.get('name') or 'Poll'}", "poll"

    button_reply = _as_dict(message.get("buttonsResponseMessage"))
    if button_reply:
        return str(button_reply.get("selectedDisplayText") or "[Button reply]"), "text"

    list_reply = _as_dict(message.get("listResponseMessage"))
    if list_reply:
        title = list_reply.get("title") or list_reply.get("selectedRowId") or "List reply"
        return f"[List reply] {title}", "text"

    template_reply = _as_dict(message.get("templateButtonReplyMessage"))
    if template_reply:
        return str(template_reply.get("selectedDisplayText") or "[Button reply]"), "text"

    return None


def parse_baileys_payload(raw_json: str | bytes, fallback_mid: str | None = None) -> dict | None:
    if isinstance(raw_json, bytes):
        try:
            raw_json = raw_json.decode("utf-8")
        except UnicodeDecodeError:
            return None

    try:
        data = json.loads(raw_json)
    except (json.JSONDecodeError, TypeError):
        return None

    if not isinstance(data, dict):
        return None

    content = _as_dict(data.get("content"))
    key = _as_dict(content.get("key")) or _as_dict(data.get("key"))
    message = _as_dict(content.get("message")) or _as_dict(data.get("message"))
    if not key or not message:
        return None

    remote_jid = _normalize_jid(key.get("remoteJid"))
    if not remote_jid or remote_jid == "status@broadcast" or remote_jid.endswith(_GROUP_SUFFIXES):
        return None

    alt_jid = _normalize_jid(key.get("remoteJidAlt"))
    canonical_jid = alt_jid if _is_phone_jid(alt_jid) else remote_jid
    if not _is_phone_jid(canonical_jid) and _is_phone_jid(remote_jid):
        canonical_jid = remote_jid

    phone_number = canonical_jid.split("@", 1)[0]
    from_me = 1 if key.get("fromMe") else 0

    username = key.get("remoteJidUsername")
    push_name = data.get("pushName") or content.get("pushName")
    raw_display_name = username or (None if from_me else push_name)
    display_name = str(raw_display_name).lstrip("@").strip() if raw_display_name else phone_number
    if not display_name:
        return None

    extracted = _extract_content(message)
    if extracted is None:
        return None
    text, message_type = extracted

    mid = key.get("id") or fallback_mid
    if not mid:
        return None

    return {
        "mid": str(mid),
        "chat_jid": canonical_jid,
        "display_name": display_name,
        "phone_number": phone_number,
        "from_me": from_me,
        "content": text,
        "msg_type": message_type,
        "message_timestamp": message.get("messageTimestamp") or content.get("messageTimestamp"),
    }


def _coerce_datetime(value: Any) -> datetime | None:
    if value is None:
        return None

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        timestamp = float(value)
        if timestamp > 10_000_000_000:
            timestamp /= 1000
        try:
            return datetime.fromtimestamp(timestamp, tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None

    if isinstance(value, dict):
        numeric = _as_int(value)
        return _coerce_datetime(numeric) if numeric is not None else None

    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None
    if text.isdigit():
        return _coerce_datetime(int(text))

    text = text.replace(" +", "+").replace("Z", "+00:00")
    if text.endswith(" UTC"):
        text = text[:-4] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def normalize_timestamp(*values: Any) -> str:
    for value in values:
        parsed = _coerce_datetime(value)
        if parsed is not None:
            return parsed.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _quote_sqlite_path(path: Path) -> str:
    return quote(str(path.resolve()), safe="/")


def extract_new_messages(
    web_db: sqlite3.Connection,
    last_raw_id: int,
    raw_db_path: Path | None = None,
) -> tuple[int, int]:
    source_path = raw_db_path or settings.raw_db_path
    raw_uri = f"file:{_quote_sqlite_path(source_path)}?mode=ro"
    raw_conn = sqlite3.connect(raw_uri, uri=True, timeout=30)
    raw_conn.row_factory = sqlite3.Row

    try:
        rows = raw_conn.execute(
            """
            SELECT id, mid, m, createdAt, "delete"
            FROM messages
            WHERE id > ?
            ORDER BY id ASC
            """,
            (last_raw_id,),
        ).fetchall()

        added = 0
        max_id = last_raw_id

        for row in rows:
            raw_id = int(row["id"])
            max_id = max(max_id, raw_id)
            if int(row["delete"] or 0) != 0:
                continue

            parsed = parse_baileys_payload(row["m"], fallback_mid=row["mid"])
            if parsed is None:
                continue

            timestamp = normalize_timestamp(
                row["createdAt"],
                parsed.get("message_timestamp"),
            )

            existing = web_db.execute(
                "SELECT 1 FROM messages WHERE id = ?",
                (parsed["mid"],),
            ).fetchone()
            if existing is not None:
                continue

            web_db.execute(
                """
                INSERT INTO chats
                    (jid, display_name, phone_number, last_message, last_timestamp, is_renamed)
                VALUES (?, ?, ?, ?, ?, 0)
                ON CONFLICT(jid) DO UPDATE SET
                    phone_number = CASE
                        WHEN excluded.phone_number != '' THEN excluded.phone_number
                        ELSE chats.phone_number
                    END,
                    display_name = CASE
                        WHEN chats.is_renamed = 0
                         AND excluded.display_name != ''
                         AND excluded.display_name != excluded.phone_number
                        THEN excluded.display_name
                        ELSE chats.display_name
                    END,
                    last_message = CASE
                        WHEN excluded.last_timestamp >= chats.last_timestamp
                        THEN excluded.last_message
                        ELSE chats.last_message
                    END,
                    last_timestamp = CASE
                        WHEN excluded.last_timestamp >= chats.last_timestamp
                        THEN excluded.last_timestamp
                        ELSE chats.last_timestamp
                    END
                """,
                (
                    parsed["chat_jid"],
                    parsed["display_name"],
                    parsed["phone_number"],
                    parsed["content"],
                    timestamp,
                ),
            )
            web_db.execute(
                """
                INSERT INTO messages
                    (id, chat_jid, from_me, content, msg_type, timestamp)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    parsed["mid"],
                    parsed["chat_jid"],
                    parsed["from_me"],
                    parsed["content"],
                    parsed["msg_type"],
                    timestamp,
                ),
            )
            added += 1

        return added, max_id
    finally:
        raw_conn.close()


def _stat_or_none(sftp: paramiko.SFTPClient, path: str) -> Any | None:
    try:
        return sftp.stat(path)
    except FileNotFoundError:
        return None


def _snapshot_fingerprint(sftp: paramiko.SFTPClient, remote_db_path: str) -> str:
    snapshot = {}
    for suffix in ("", "-wal", "-shm"):
        stat = _stat_or_none(sftp, f"{remote_db_path}{suffix}")
        snapshot[suffix or "main"] = (
            None
            if stat is None
            else {
                "mtime": getattr(stat, "st_mtime", None),
                "size": getattr(stat, "st_size", None),
            }
        )
    return json.dumps(snapshot, sort_keys=True, separators=(",", ":"))


def _download_snapshot(
    sftp: paramiko.SFTPClient,
    remote_db_path: str,
    raw_db_path: Path,
) -> None:
    raw_db_path.parent.mkdir(parents=True, exist_ok=True)
    downloaded: dict[str, Path] = {}

    try:
        for suffix in ("", "-wal", "-shm"):
            remote_path = f"{remote_db_path}{suffix}"
            if _stat_or_none(sftp, remote_path) is None:
                continue
            temp_path = Path(f"{raw_db_path}{suffix}.download")
            sftp.get(remote_path, str(temp_path))
            downloaded[suffix] = temp_path

        main_file = downloaded.get("")
        if main_file is None:
            raise FileNotFoundError(f"Remote database not found: {remote_db_path}")

        os.replace(main_file, raw_db_path)
        for suffix in ("-wal", "-shm"):
            target = Path(f"{raw_db_path}{suffix}")
            temp_path = downloaded.get(suffix)
            if temp_path is not None:
                os.replace(temp_path, target)
            else:
                target.unlink(missing_ok=True)
    finally:
        for temp_path in downloaded.values():
            temp_path.unlink(missing_ok=True)


def _open_sftp() -> tuple[paramiko.SSHClient, paramiko.SFTPClient]:
    if not settings.sftp_host or not settings.sftp_user or not settings.sftp_pass:
        raise RuntimeError("SFTP_HOST, SFTP_USER, and SFTP_PASS must be configured")

    client = paramiko.SSHClient()
    if settings.sftp_known_hosts_path:
        client.load_system_host_keys()
        client.load_host_keys(str(settings.sftp_known_hosts_path))
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
    else:
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        client.connect(
            hostname=settings.sftp_host,
            port=settings.sftp_port,
            username=settings.sftp_user,
            password=settings.sftp_pass,
            timeout=settings.sftp_timeout_seconds,
            banner_timeout=settings.sftp_timeout_seconds,
            auth_timeout=settings.sftp_timeout_seconds,
            look_for_keys=False,
            allow_agent=False,
        )
        return client, client.open_sftp()
    except Exception:
        client.close()
        raise


def _get_sync_state() -> sqlite3.Row:
    with web_db_session() as conn:
        return conn.execute(
            """
            SELECT last_remote_mtime, last_raw_id, last_source_fingerprint
            FROM sync_state
            WHERE id = 1
            """
        ).fetchone()


def _record_sync_error(message: str) -> None:
    try:
        with web_db_session() as conn:
            conn.execute(
                """
                UPDATE sync_state
                SET last_sync_status = ?, last_error = ?, updated_at = CURRENT_TIMESTAMP
                WHERE id = 1
                """,
                (f"error: {message}", message),
            )
    except Exception:
        logger.exception("Could not persist sync error state")


def run_sync_job(force: bool = False) -> dict:
    if not _SYNC_LOCK.acquire(blocking=False):
        return {"status": "busy", "reason": "A sync is already running"}

    client: paramiko.SSHClient | None = None
    try:
        init_web_db()
        state = _get_sync_state()
        last_raw_id = int(state["last_raw_id"] or 0)

        client, sftp = _open_sftp()
        remote_stat = sftp.stat(settings.remote_db_path)
        fingerprint = _snapshot_fingerprint(sftp, settings.remote_db_path)

        if (
            not force
            and fingerprint == state["last_source_fingerprint"]
            and settings.raw_db_path.exists()
        ):
            return {"status": "skipped", "reason": "No remote changes"}

        _download_snapshot(sftp, settings.remote_db_path, settings.raw_db_path)

        with web_db_session() as conn:
            added_count, new_max_id = extract_new_messages(conn, last_raw_id)
            conn.execute(
                """
                UPDATE sync_state
                SET last_remote_mtime = ?,
                    last_raw_id = ?,
                    last_source_fingerprint = ?,
                    last_sync_status = ?,
                    last_error = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = 1
                """,
                (
                    getattr(remote_stat, "st_mtime", 0),
                    new_max_id,
                    fingerprint,
                    f"synced ({added_count} new)",
                ),
            )

        logger.info("SFTP sync complete: %s new messages", added_count)
        return {
            "status": "synced",
            "new_messages": added_count,
            "last_raw_id": new_max_id,
        }
    except Exception as exc:
        logger.exception("SFTP sync failed")
        _record_sync_error(str(exc))
        raise
    finally:
        if client is not None:
            client.close()
        _SYNC_LOCK.release()


def run_scheduled_sync_job() -> None:
    # run_sync_job records the error state itself.
    with suppress(Exception):
        run_sync_job()
