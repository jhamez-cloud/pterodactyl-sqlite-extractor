# Pterodactyl SQLite Extractor Backend

FastAPI service that periodically copies a WhatsApp Baileys SQLite database from a
Pterodactyl VPS over SFTP, extracts individual conversations, and serves them as a light
read-only JSON API for the chat dashboard.

Group chats, broadcasts, statuses, and newsletter threads are intentionally excluded. The
local `web_chats.db` contains only the normalized chat/message fields needed by the frontend.

## How it works

1. APScheduler wakes the sync worker every `SYNC_INTERVAL_SECONDS`.
2. The worker compares a fingerprint of the remote `.db`, `-wal`, and `-shm` files.
3. Changed snapshots are downloaded to `data/raw_bot.db` and swapped into place.
4. New rows (`id > last_raw_id`) are parsed and upserted into `data/web_chats.db`.
5. FastAPI serves chats and messages from the slim local database.

The SSH connection uses password authentication from `.env`. Set
`SFTP_KNOWN_HOSTS_PATH` to enable strict host-key verification.

## Setup

```bash
cp .env.example .env
# Fill in the Pterodactyl SFTP values in .env

uv sync
uv run uvicorn app.main:app --reload --workers 1
```

The API is available at `http://localhost:8000`, with interactive docs at
`http://localhost:8000/docs`.

For a production-style run:

```bash
uv run uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```

`--workers 1` is required so each process does not start its own SFTP scheduler.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `SFTP_HOST` | required | Pterodactyl node hostname |
| `SFTP_PORT` | `2022` | SFTP port |
| `SFTP_USER` | required | Pterodactyl SFTP username |
| `SFTP_PASS` | required | Pterodactyl SFTP password |
| `REMOTE_DB_PATH` | `/database.db` | Remote SQLite path |
| `SFTP_KNOWN_HOSTS_PATH` | unset | Optional known_hosts file for strict verification |
| `SFTP_TIMEOUT_SECONDS` | `30` | SSH connect/auth timeout |
| `RAW_DB_PATH` | `./data/raw_bot.db` | Downloaded source snapshot |
| `WEB_DB_PATH` | `./data/web_chats.db` | Normalized frontend database |
| `SYNC_INTERVAL_SECONDS` | `60` | Scheduler interval |
| `SYNC_ON_STARTUP` | `false` | Trigger a sync immediately when the API starts |
| `CORS_ORIGINS` | `["http://localhost:3000"]` | JSON array of allowed frontend origins |

`CORS_ORIGINS` must be valid JSON when set through the environment.

## API

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/api/chats` | Individual chats, newest activity first; supports `?search=` |
| `GET` | `/api/chats/{jid}/messages` | Latest messages for a chat; supports `limit` and `offset` |
| `PATCH` | `/api/chats/{jid}` | Rename a chat locally; the rename survives future syncs |
| `POST` | `/api/sync` | Queue an immediate sync in the background |
| `GET` | `/api/sync/status` | Cursor, last status, last error, and whether a sync is running |
| `GET` | `/api/health` | Liveness check |

## Sync behavior notes

- WAL files are included in change detection, so writes that have not yet been checkpointed
  into the main `.db` still trigger a sync.
- Downloads and file replacement are protected by a process-local lock. Do not run multiple
  Uvicorn workers against the same data volume.
- Message timestamps are normalized to UTC ISO-8601 strings for reliable ordering.
- `remoteJidAlt` is preferred when it contains a phone JID, which prevents an `@lid` and an
  `@s.whatsapp.net` thread from splitting into two contacts.
- Local renames set `chats.is_renamed = 1`; subsequent syncs update the last message and
  timestamp but preserve the chosen name.
- The extractor only advances its cursor after parsing a snapshot. If extraction fails, the
  next scheduled sync retries from the same cursor.

## Tests

```bash
uv run pytest
uv run ruff check .
```

