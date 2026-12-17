# Pterodactyl SQLite Extractor Backend

FastAPI service that periodically extracts new WhatsApp Baileys messages from a Pterodactyl
VPS over SFTP, normalizes individual conversations, and serves them as a light read-only JSON
API for the chat dashboard.

Group chats, broadcasts, statuses, and newsletter threads are intentionally excluded. The
local `web_chats.db` contains only the normalized chat/message fields needed by the frontend.

## How it works

1. APScheduler wakes the sync worker every `SYNC_INTERVAL_SECONDS`.
2. The worker uploads a small export plugin once and writes a request file through SFTP.
3. The plugin on the bot exports `messages.id > last_raw_id` plus rows already marked
   deleted to a tiny SQLite file. When `TRACK_SESSION` is set, only rows from that bot
   session are exported.
4. The backend downloads that file, parses new rows, canonicalizes LID/phone aliases, and
   upserts them into `data/web_chats.db`.
5. FastAPI serves chats and messages from the slim local database.

The normal sync path downloads a few kilobytes instead of the full 100 MB+ `messages.db`.
If the export worker is unavailable, the backend falls back to the original full-snapshot
path unless `EXPORT_FALLBACK_FULL_SNAPSHOT=false` or `TRACK_SESSION` is set (tracked sessions
require the incremental worker so unrelated sessions are not imported).

The SSH connection uses password authentication from `.env`. Set
`SFTP_KNOWN_HOSTS_PATH` to enable strict host-key verification.

## Setup

```bash
cp .env.example .env
# Fill in the Pterodactyl SFTP values in .env

# Debian/Ubuntu: required for repairing snapshots captured during writes
sudo apt install sqlite3

uv sync
uv run uvicorn app.main:app --reload --workers 1
```

Install the incremental export worker once (the bot must restart to load a new plugin):

```bash
uv run python -m app.install_export_plugin --restart
```

The backend also uploads the plugin automatically when it changes. A restart is only needed
to load a new plugin version; normal syncs use SFTP request files and do not restart anything.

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
| `SFTP_HOST` | required | Pterodactyl node hostname only; no `sftp://` scheme or port |
| `SFTP_PORT` | `2022` | SFTP port |
| `SFTP_USER` | required | Pterodactyl SFTP username |
| `SFTP_PASS` | required | Pterodactyl SFTP password |
| `REMOTE_DB_PATH` | `/database.db` | Legacy full-snapshot fallback path (the incremental worker auto-detects `msgstore.db` / `messages.db`) |
| `SFTP_KNOWN_HOSTS_PATH` | unset | Optional known_hosts file for strict verification |
| `SFTP_TIMEOUT_SECONDS` | `30` | SSH connect/auth timeout |
| `PTERO_PANEL_URL` | unset | Pterodactyl panel URL used for the one-time restart helper |
| `PTERO_CLIENT_KEY` | unset | Pterodactyl Client API key; keep it in `.env` only |
| `PTERO_SERVER_IDENTIFIER` | unset | Server identifier, for example `21d1e40e` |
| `PTERO_TIMEOUT_SECONDS` | `20` | Pterodactyl API timeout |
| `RAW_DB_PATH` | `./data/raw_bot.db` | Downloaded source snapshot |
| `WEB_DB_PATH` | `./data/web_chats.db` | Normalized frontend database |
| `SYNC_INTERVAL_SECONDS` | `60` | Scheduler interval |
| `SYNC_ON_STARTUP` | `false` | Trigger a sync immediately when the API starts |
| `EXPORT_ENABLED` | `true` | Prefer the incremental export worker |
| `EXPORT_PLUGIN_DIR` | `/levanter/plugins` | Remote bot plugin directory |
| `EXPORT_TEMP_DIR` | `/levanter/temp` | Remote request/output directory |
| `EXPORT_TIMEOUT_SECONDS` | `45` | How long to wait for one export |
| `EXPORT_POLL_SECONDS` | `0.75` | SFTP polling interval while an export runs |
| `EXPORT_PLUGIN_STALE_SECONDS` | `120` | Heartbeat age before the worker is considered offline |
| `EXPORT_FALLBACK_FULL_SNAPSHOT` | `true` | Fall back to the full `.db` download if export fails |
| `TRACK_SESSION` | `1` | Bot session index to mirror (`session2` in `config.json`); set empty to export all sessions |
| `CORS_ORIGINS` | `["http://localhost:3000"]` | JSON array of allowed frontend origins |

`CORS_ORIGINS` must be valid JSON when set through the environment.

For a Pterodactyl file-editor URL ending in `#/levanter/messages.db`, use
`REMOTE_DB_PATH=/levanter/messages.db`. The path is relative to the SFTP user's server root, not
the panel's `/server/<uuid>/files/edit` URL.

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

- **Incremental export is the default.** The plugin queries only rows above the stored
  cursor and writes a compact SQLite file with an `export_meta` table. This avoids
  re-downloading the full 135 MB database for every check.
- **Both Baileys message-store layouts are supported.** The worker prefers the live
  `msgstore.db` (protobuf `raw` column) and falls back to the legacy `messages.db` JSON
  layout. It decodes protobuf payloads with the bot's installed `baileys` package, so the
  Python extractor still receives the same normalized JSON shape.
- **Source switches reset the cursor once.** If the bot moves from `messages.db` to
  `msgstore.db`, the backend starts that new source at row ID `0`; existing rows in
  `web_chats.db` are kept and the new messages are appended.
- WAL files are included in change detection, so writes that have not yet been checkpointed
  into the main `.db` still trigger a sync.
- The WhatsApp bot keeps writing while the snapshot downloads. The downloader appends any
  tail growth that happens during transfer, then runs `PRAGMA quick_check`. If the copy is
  torn, it automatically rebuilds a consistent database with the `sqlite3 .recover` command
  before extraction. Install the `sqlite3` CLI for this recovery step.
- Extractions overlap the last 500 raw row IDs so a message written at the download boundary
  is picked up on the next sync instead of being skipped.
- Downloads and file replacement are protected by a process-local lock. Do not run multiple
  Uvicorn workers against the same data volume.
- Message timestamps are normalized to UTC ISO-8601 strings for reliable ordering.
- `remoteJidAlt` is preferred when it contains a phone JID, which prevents an `@lid` and an
  `@s.whatsapp.net` thread from splitting into two contacts.
- Local renames set `chats.is_renamed = 1`; subsequent syncs update the last message and
  timestamp but preserve the chosen name.
- Deleted WhatsApp messages are retained with their original content and stored with
  `messages.is_deleted = 1`. The export worker re-exports deleted rows on later syncs so an
  already-imported message is marked deleted without re-downloading the full database.
- The API returns `is_deleted` on every message so the reader can render a deleted marker.
- The extractor only advances its cursor after parsing a snapshot. If extraction fails, the
  next scheduled sync retries from the same cursor.
- If the bot has not loaded the export plugin yet, the API status shows a full-snapshot sync.
  Run `uv run python -m app.install_export_plugin --restart` once to activate incremental mode.

## Tests

```bash
uv run pytest
uv run ruff check .
```

