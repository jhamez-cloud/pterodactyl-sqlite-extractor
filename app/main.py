from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, field_validator

from app.config import settings
from app.database import init_web_db, web_db_session
from app.sftp_sync import run_scheduled_sync_job, sync_is_running

scheduler = BackgroundScheduler()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_web_db()
    scheduler.add_job(
        run_scheduled_sync_job,
        "interval",
        seconds=settings.sync_interval_seconds,
        id="sftp_sync",
        max_instances=1,
        coalesce=True,
        replace_existing=True,
    )
    if settings.sync_on_startup:
        scheduler.add_job(
            run_scheduled_sync_job,
            "date",
            run_date=datetime.now(UTC),
            id="sftp_sync_startup",
            replace_existing=True,
        )
    scheduler.start()
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(
    title="WhatsApp Chat Extractor API",
    description="Read-only WhatsApp conversations extracted from a Pterodactyl SQLite database.",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class RenameChatPayload(BaseModel):
    display_name: str = Field(min_length=1, max_length=120)

    @field_validator("display_name")
    @classmethod
    def strip_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("display_name cannot be blank")
        return value


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/api/chats")
def list_individual_chats(search: str = Query(default="", max_length=120)):
    with web_db_session() as db:
        if search.strip():
            query = f"%{search.strip()}%"
            rows = db.execute(
                """
                SELECT jid, display_name, phone_number, last_message, last_timestamp, is_renamed
                FROM chats
                WHERE display_name LIKE ? OR phone_number LIKE ?
                ORDER BY last_timestamp DESC
                """,
                (query, query),
            ).fetchall()
        else:
            rows = db.execute(
                """
                SELECT jid, display_name, phone_number, last_message, last_timestamp, is_renamed
                FROM chats
                ORDER BY last_timestamp DESC
                """
            ).fetchall()
    return [dict(row) for row in rows]


@app.get("/api/chats/{jid}/messages")
def get_chat_messages(
    jid: str,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    with web_db_session() as db:
        chat = db.execute("SELECT * FROM chats WHERE jid = ?", (jid,)).fetchone()
        if chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")

        total = db.execute(
            "SELECT COUNT(*) FROM messages WHERE chat_jid = ?",
            (jid,),
        ).fetchone()[0]
        rows = db.execute(
            """
            SELECT id, from_me, content, msg_type, timestamp, is_deleted
            FROM messages
            WHERE chat_jid = ?
            ORDER BY timestamp DESC, id DESC
            LIMIT ? OFFSET ?
            """,
            (jid, limit, offset),
        ).fetchall()

    messages = []
    for row in reversed(rows):
        item = dict(row)
        item["sender_type"] = "me" if item["from_me"] == 1 else "other"
        messages.append(item)

    return {
        "chat": dict(chat),
        "messages": messages,
        "total": total,
        "has_more": offset + len(messages) < total,
        "grouped": {
            "sent_by_me": [message for message in messages if message["from_me"] == 1],
            "sent_by_other": [message for message in messages if message["from_me"] == 0],
        },
    }


@app.patch("/api/chats/{jid}")
def rename_chat(jid: str, payload: RenameChatPayload):
    with web_db_session() as db:
        cursor = db.execute(
            "UPDATE chats SET display_name = ?, is_renamed = 1 WHERE jid = ?",
            (payload.display_name, jid),
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Chat not found")
        chat = db.execute(
            """
            SELECT jid, display_name, phone_number, last_message, last_timestamp, is_renamed
            FROM chats
            WHERE jid = ?
            """,
            (jid,),
        ).fetchone()
    return dict(chat)


@app.post("/api/sync", status_code=status.HTTP_202_ACCEPTED)
def trigger_manual_sync(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_scheduled_sync_job)
    return {"message": "SFTP sync queued"}


@app.get("/api/sync/status")
def get_sync_status():
    with web_db_session() as db:
        row = db.execute(
            """
            SELECT last_remote_mtime, last_raw_id, last_raw_source, last_tracked_session,
                   last_source_fingerprint,
                   last_sync_mode, last_download_bytes,
                   last_sync_status, last_error, updated_at
            FROM sync_state
            WHERE id = 1
            """
        ).fetchone()
    result = dict(row)
    result["is_syncing"] = sync_is_running()
    return result
