from __future__ import annotations

import json
import logging
import os
import shutil
import socket
import sqlite3
import subprocess
import threading
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import paramiko

from app.config import settings
from app.database import init_web_db, web_db_session
from app.remote_export import (
    RemoteExportError,
    cleanup_export,
    ensure_export_plugin,
    export_plugin_status,
    request_export,
    wait_for_export,
)

logger = logging.getLogger(__name__)

_SYNC_LOCK = threading.Lock()

_CURSOR_OVERLAP = 500
_TAIL_CATCHUP_ROUNDS = 3
_DOWNLOAD_CHUNK_SIZE = 1024 * 1024
_PREFETCH_CONCURRENCY = 64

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


def _is_lid_jid(jid: str) -> bool:
    return jid.endswith("@lid")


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


def parse_baileys_payload(
    raw_json: str | bytes,
    fallback_mid: str | None = None,
    contact_aliases: dict[str, str] | None = None,
) -> dict | None:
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
    if not _is_phone_jid(canonical_jid) and contact_aliases:
        mapped_jid = contact_aliases.get(canonical_jid)
        if mapped_jid and _is_phone_jid(mapped_jid):
            canonical_jid = mapped_jid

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


def _sqlite_is_healthy(path: Path) -> bool:
    try:
        conn = sqlite3.connect(
            f"file:{_quote_sqlite_path(path)}?mode=ro",
            uri=True,
            timeout=30,
        )
        try:
            rows = conn.execute("PRAGMA quick_check").fetchall()
        finally:
            conn.close()
    except sqlite3.DatabaseError:
        return False

    return bool(rows) and all(str(row[0]).lower() == "ok" for row in rows)


def _recover_snapshot(path: Path) -> None:
    sqlite_cli = shutil.which("sqlite3")
    if sqlite_cli is None:
        raise RuntimeError(
            "The downloaded SQLite snapshot was captured while the live database was being "
            "written and needs repair, but the sqlite3 CLI is not installed. Install sqlite3 "
            "or pause the WhatsApp bot while syncing."
        )

    recovered_path = Path(f"{path}.recovered")
    recovered_path.unlink(missing_ok=True)

    recover_proc = subprocess.Popen(
        [sqlite_cli, f"file:{path}?mode=ro", ".recover"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    apply_proc = subprocess.Popen(
        [sqlite_cli, str(recovered_path)],
        stdin=recover_proc.stdout,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    if recover_proc.stdout is not None:
        recover_proc.stdout.close()

    apply_err = apply_proc.communicate()[1]
    recover_err = recover_proc.communicate()[1]

    try:
        if recover_proc.returncode != 0 or apply_proc.returncode != 0:
            detail = (apply_err or recover_err).decode("utf-8", errors="replace").strip()
            reason = detail or "sqlite3 .recover failed"
            raise RuntimeError(f"Could not repair the downloaded SQLite snapshot: {reason}")
        if not _sqlite_is_healthy(recovered_path):
            raise RuntimeError("sqlite3 .recover produced an unreadable snapshot")

        os.replace(recovered_path, path)
        for suffix in ("-wal", "-shm"):
            Path(f"{path}{suffix}").unlink(missing_ok=True)
    finally:
        recovered_path.unlink(missing_ok=True)


def _prepare_snapshot(path: Path) -> bool:
    if _sqlite_is_healthy(path):
        return False

    logger.warning(
        "Downloaded SQLite snapshot changed during transfer; rebuilding it with sqlite3 .recover"
    )
    _recover_snapshot(path)
    return True


def _load_contact_aliases(path: Path) -> dict[str, str]:
    uri = f"file:{_quote_sqlite_path(path)}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=30)
    try:
        table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'contact_aliases'"
        ).fetchone()
        if table is None:
            return {}
        rows = conn.execute("SELECT lid_jid, phone_jid FROM contact_aliases").fetchall()
    finally:
        conn.close()

    aliases: dict[str, str] = {}
    for lid, phone in rows:
        lid_jid = _normalize_jid(lid)
        phone_jid = _normalize_jid(phone)
        if _is_lid_jid(lid_jid) and _is_phone_jid(phone_jid):
            aliases[lid_jid] = phone_jid
    return aliases


def _merged_display_name(lid_chat: sqlite3.Row, phone_chat: sqlite3.Row, phone_number: str) -> str:
    candidates = (lid_chat, phone_chat)
    renamed = [row for row in candidates if int(row["is_renamed"] or 0) == 1]
    if renamed:
        renamed.sort(key=lambda row: str(row["last_timestamp"] or ""), reverse=True)
        return str(renamed[0]["display_name"] or phone_number)

    def _score(row: sqlite3.Row) -> tuple[bool, str]:
        name = str(row["display_name"] or "").strip()
        informative = (
            bool(name)
            and name != str(row["phone_number"] or "")
            and name != phone_number
            and not name.isdigit()
        )
        return informative, str(row["last_timestamp"] or "")

    best = max(candidates, key=_score)
    best_name = str(best["display_name"] or "").strip()
    if not best_name or best_name.isdigit() or best_name == str(best["phone_number"] or ""):
        return phone_number
    return best_name


def _merge_aliased_chats(web_db: sqlite3.Connection, aliases: dict[str, str]) -> int:
    lid_chats = {
        row["jid"]: row
        for row in web_db.execute(
            """
            SELECT jid, display_name, phone_number, last_message, last_timestamp, is_renamed
            FROM chats
            WHERE jid LIKE '%@lid'
            """
        ).fetchall()
    }
    if not lid_chats:
        return 0

    merged = 0
    for lid_jid, phone_jid in aliases.items():
        if lid_jid == phone_jid or not _is_lid_jid(lid_jid) or not _is_phone_jid(phone_jid):
            continue

        lid_chat = lid_chats.get(lid_jid)
        if lid_chat is None:
            continue

        phone_chat = web_db.execute(
            """
            SELECT jid, display_name, phone_number, last_message, last_timestamp, is_renamed
            FROM chats
            WHERE jid = ?
            """,
            (phone_jid,),
        ).fetchone()
        phone_number = phone_jid.split("@", 1)[0]

        if phone_chat is None:
            web_db.execute(
                """
                INSERT INTO chats
                    (jid, display_name, phone_number, last_message, last_timestamp, is_renamed)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    phone_jid,
                    lid_chat["display_name"],
                    phone_number,
                    lid_chat["last_message"],
                    lid_chat["last_timestamp"],
                    int(lid_chat["is_renamed"] or 0),
                ),
            )
        else:
            display_name = _merged_display_name(lid_chat, phone_chat, phone_number)
            is_renamed = 1 if (lid_chat["is_renamed"] or phone_chat["is_renamed"]) else 0
            use_lid_latest = str(lid_chat["last_timestamp"] or "") > str(
                phone_chat["last_timestamp"] or ""
            )
            last_message = (
                lid_chat["last_message"] if use_lid_latest else phone_chat["last_message"]
            )
            last_timestamp = (
                lid_chat["last_timestamp"] if use_lid_latest else phone_chat["last_timestamp"]
            )
            web_db.execute(
                """
                UPDATE chats
                SET display_name = ?, phone_number = ?, last_message = ?,
                    last_timestamp = ?, is_renamed = ?
                WHERE jid = ?
                """,
                (display_name, phone_number, last_message, last_timestamp, is_renamed, phone_jid),
            )

        web_db.execute(
            "UPDATE messages SET chat_jid = ? WHERE chat_jid = ?",
            (phone_jid, lid_jid),
        )
        web_db.execute("DELETE FROM chats WHERE jid = ?", (lid_jid,))
        merged += 1

    return merged


def extract_new_messages(
    web_db: sqlite3.Connection,
    last_raw_id: int,
    raw_db_path: Path | None = None,
) -> tuple[int, int]:
    source_path = raw_db_path or settings.raw_db_path
    contact_aliases = _load_contact_aliases(source_path)
    if contact_aliases:
        _merge_aliased_chats(web_db, contact_aliases)

    raw_uri = f"file:{_quote_sqlite_path(source_path)}?mode=ro"
    raw_conn = sqlite3.connect(raw_uri, uri=True, timeout=30)
    raw_conn.row_factory = sqlite3.Row

    try:
        rows = raw_conn.execute(
            """
            SELECT id, mid, m, createdAt, "delete"
            FROM messages
            WHERE id > ? OR COALESCE("delete", 0) != 0
            ORDER BY id ASC
            """,
            (last_raw_id,),
        ).fetchall()

        added = 0
        max_id = last_raw_id

        for row in rows:
            raw_id = int(row["id"])
            max_id = max(max_id, raw_id)
            is_deleted = 1 if int(row["delete"] or 0) != 0 else 0

            parsed = parse_baileys_payload(
                row["m"],
                fallback_mid=row["mid"],
                contact_aliases=contact_aliases,
            )
            if parsed is None:
                continue

            timestamp = normalize_timestamp(
                row["createdAt"],
                parsed.get("message_timestamp"),
            )

            existing = web_db.execute(
                "SELECT is_deleted FROM messages WHERE id = ?",
                (parsed["mid"],),
            ).fetchone()
            if existing is not None:
                if is_deleted and not int(existing["is_deleted"] or 0):
                    web_db.execute(
                        "UPDATE messages SET is_deleted = 1 WHERE id = ?",
                        (parsed["mid"],),
                    )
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
                    (id, chat_jid, from_me, content, msg_type, timestamp, is_deleted)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    parsed["mid"],
                    parsed["chat_jid"],
                    parsed["from_me"],
                    parsed["content"],
                    parsed["msg_type"],
                    timestamp,
                    is_deleted,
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


def _download_remote_file(
    sftp: paramiko.SFTPClient,
    remote_path: str,
    local_path: Path,
) -> None:
    with sftp.open(remote_path, "rb") as remote, local_path.open("wb") as local:
        initial_size = sftp.stat(remote_path).st_size
        remote.prefetch(initial_size, max_concurrent_requests=_PREFETCH_CONCURRENCY)

        offset = 0
        while offset < initial_size:
            chunk = remote.read(min(_DOWNLOAD_CHUNK_SIZE, initial_size - offset))
            if not chunk:
                break
            local.write(chunk)
            offset += len(chunk)

        for _ in range(_TAIL_CATCHUP_ROUNDS):
            remote_size = sftp.stat(remote_path).st_size
            if remote_size < offset:
                raise RuntimeError(f"Remote file shrank during download: {remote_path}")
            if remote_size == offset:
                return

            remote.seek(offset)
            while offset < remote_size:
                chunk = remote.read(min(_DOWNLOAD_CHUNK_SIZE, remote_size - offset))
                if not chunk:
                    break
                local.write(chunk)
                offset += len(chunk)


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
            _download_remote_file(sftp, remote_path, temp_path)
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
            SELECT last_remote_mtime, last_raw_id, last_raw_source, last_tracked_session,
                   last_source_fingerprint
            FROM sync_state
            WHERE id = 1
            """
        ).fetchone()


def _remote_path_for_export(source_path: str) -> str:
    container_prefix = "/home/container/"
    if source_path.startswith(container_prefix):
        return f"/{source_path[len(container_prefix) :]}"
    return settings.remote_db_path


def _run_incremental_export(
    sftp: paramiko.SFTPClient,
    state: sqlite3.Row,
    last_raw_id: int,
) -> dict | None:
    if not settings.export_enabled:
        return None

    ensure_export_plugin(sftp)
    worker_status = export_plugin_status(sftp)
    if worker_status is None:
        logger.warning(
            "Incremental export worker is not ready. The plugin is installed, but the "
            "bot must be restarted once to load it."
        )
        return None

    tracked_session = (settings.track_session or "").strip()
    last_tracked_session = str(state["last_tracked_session"] or "")
    session_changed = tracked_session != last_tracked_session
    last_raw_source = str(state["last_raw_source"] or "")
    worker_source = str(worker_status.get("source_key") or "")
    request_cursor = (
        last_raw_id
        if worker_source and worker_source == last_raw_source and not session_changed
        else 0
    )

    request_id = request_export(sftp, request_cursor, session=tracked_session or None)
    local_export = settings.raw_db_path.with_name(f"wa_export_{request_id}.db")

    try:
        result = wait_for_export(sftp, request_id, local_export)
        if tracked_session and result.session_filter != tracked_session:
            raise RemoteExportError(
                "Remote export did not honor the session filter "
                f"(expected '{tracked_session}', got '{result.session_filter or 'all'}')"
            )
        source_changed = bool(result.source_key and result.source_key != last_raw_source)
        cursor_reset = source_changed or result.cursor_reset or session_changed
        extract_cursor = 0 if cursor_reset else request_cursor
        with web_db_session() as conn:
            added_count, extracted_max_id = extract_new_messages(conn, extract_cursor, local_export)
            new_max_id = max(extract_cursor, result.max_id, extracted_max_id)
            remote_mtime = 0.0
            with suppress(OSError, FileNotFoundError):
                remote_mtime = float(
                    sftp.stat(_remote_path_for_export(result.source_path)).st_mtime
                )
            source_label = result.source_key or worker_source or "unknown source"
            sync_status = f"synced ({added_count} new, {source_label})"
            conn.execute(
                """
                UPDATE sync_state
                SET last_remote_mtime = ?,
                    last_raw_id = ?,
                    last_raw_source = ?,
                    last_tracked_session = ?,
                    last_sync_mode = 'incremental_export',
                    last_download_bytes = ?,
                    last_sync_status = ?,
                    last_error = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = 1
                """,
                (
                    remote_mtime,
                    new_max_id,
                    result.source_key or worker_source,
                    tracked_session,
                    result.size_bytes,
                    sync_status,
                ),
            )

        logger.info(
            "Incremental export sync complete: %s new messages, %s bytes downloaded",
            added_count,
            result.size_bytes,
        )
        return {
            "status": "synced",
            "mode": "incremental_export",
            "source": result.source_key,
            "source_changed": source_changed,
            "cursor_reset": result.cursor_reset,
            "session_changed": session_changed,
            "tracked_session": tracked_session,
            "new_messages": added_count,
            "exported_rows": result.row_count,
            "download_bytes": result.size_bytes,
            "last_raw_id": new_max_id,
        }
    finally:
        cleanup_export(sftp, request_id)
        local_export.unlink(missing_ok=True)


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


def _format_sync_error(exc: Exception) -> str:
    if isinstance(exc, socket.gaierror):
        return (
            f"Cannot resolve SFTP host '{settings.sftp_host}'. "
            "Use only the hostname, for example node.example.com, not sftp://host:port."
        )
    if isinstance(exc, paramiko.AuthenticationException):
        return f"SFTP authentication failed for user '{settings.sftp_user}'."
    if isinstance(exc, FileNotFoundError):
        return f"Remote database not found at '{settings.remote_db_path}'."
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return f"Timed out connecting to {settings.sftp_host}:{settings.sftp_port}."
    message = str(exc).strip()
    return message or exc.__class__.__name__


def run_sync_job(force: bool = False) -> dict:
    if not _SYNC_LOCK.acquire(blocking=False):
        return {"status": "busy", "reason": "A sync is already running"}

    client: paramiko.SSHClient | None = None
    try:
        init_web_db()
        state = _get_sync_state()
        last_raw_id = int(state["last_raw_id"] or 0)
        tracked_session = (settings.track_session or "").strip()

        if tracked_session and not settings.export_enabled:
            raise RuntimeError(
                "Session tracking requires EXPORT_ENABLED=true so the incremental "
                "export worker can filter sessions."
            )

        client, sftp = _open_sftp()

        try:
            export_result = _run_incremental_export(sftp, state, last_raw_id)
        except RemoteExportError as exc:
            if tracked_session or not settings.export_fallback_full_snapshot:
                raise
            logger.warning("Incremental export failed; falling back to a full snapshot: %s", exc)
        else:
            if export_result is not None:
                return export_result
            if tracked_session:
                raise RuntimeError(
                    "Session tracking requires the incremental export worker. "
                    "Install the export plugin and restart the bot once."
                )

        remote_stat = sftp.stat(settings.remote_db_path)
        fingerprint = _snapshot_fingerprint(sftp, settings.remote_db_path)

        if (
            not force
            and fingerprint == state["last_source_fingerprint"]
            and settings.raw_db_path.exists()
        ):
            return {"status": "skipped", "reason": "No remote changes"}

        _download_snapshot(sftp, settings.remote_db_path, settings.raw_db_path)
        recovered = _prepare_snapshot(settings.raw_db_path)
        remote_stat = sftp.stat(settings.remote_db_path)
        fingerprint = _snapshot_fingerprint(sftp, settings.remote_db_path)

        with web_db_session() as conn:
            extract_cursor = max(0, last_raw_id - _CURSOR_OVERLAP)
            added_count, extracted_max_id = extract_new_messages(conn, extract_cursor)
            new_max_id = max(last_raw_id, extracted_max_id)
            status = f"synced ({added_count} new"
            status += ", recovered snapshot)" if recovered else ")"
            conn.execute(
                """
                UPDATE sync_state
                SET last_remote_mtime = ?,
                    last_raw_id = ?,
                    last_raw_source = 'full_snapshot',
                    last_tracked_session = '',
                    last_source_fingerprint = ?,
                    last_sync_mode = 'full_snapshot',
                    last_download_bytes = ?,
                    last_sync_status = ?,
                    last_error = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = 1
                """,
                (
                    getattr(remote_stat, "st_mtime", 0),
                    new_max_id,
                    fingerprint,
                    settings.raw_db_path.stat().st_size,
                    status,
                ),
            )

        logger.info("SFTP sync complete: %s new messages", added_count)
        return {
            "status": "synced",
            "new_messages": added_count,
            "last_raw_id": new_max_id,
        }
    except Exception as exc:
        error = _format_sync_error(exc)
        logger.error("SFTP sync failed: %s", error)
        logger.debug("SFTP sync failure details", exc_info=True)
        _record_sync_error(error)
        raise
    finally:
        if client is not None:
            client.close()
        _SYNC_LOCK.release()


def run_scheduled_sync_job() -> None:
    # run_sync_job records the error state itself.
    with suppress(Exception):
        run_sync_job()
